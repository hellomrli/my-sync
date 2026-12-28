# 网盘适配器

适配器只负责「路径 → 网盘 API」的翻译，不参与备份或双向同步的领域决策。
统一契约见 `crates/mysync-core/src/provider.rs`。

状态说明：
- **已实现**：完整走通代码路径，编译与纯逻辑单测通过；
- **已联调**：用真实账号跑过（当前**没有**任何一家做到，因为本项目没有账号凭据）；
- **明确不支持**：返回 `ProviderError::Unsupported`，不会静默成功。

---

## WebDAV（官方协议，测试基准）

- 地址：`account.endpoint`，如 `https://dav.jianguoyun.com/dav/`
- 认证：Basic（`username` / `password`）或 Bearer（`token`）
- 实现：`PROPFIND Depth 0/1` 取属性，`MKCOL` 建目录，`PUT` 上传，`MOVE`/`COPY`，`DELETE`，`GET` 下载
- 细节：
  - ≤32MiB 整块读入内存（带 `Content-Length`，兼容性最好），更大的走 chunked 流式；
  - 附带 `X-OC-Mtime`（Nextcloud 会采用）；
  - `MKCOL` 405 视为「已存在」，再 `stat` 确认是目录才放行；
  - `stat` 收到 HTTP 404 表示该资源不存在；列目录收到 404 则是扫描失败，不当成空目录。
  - `PROPFIND` 要求完整的 HTTP 207 / UTF-8 `DAV:multistatus`，包含请求资源自身。只有成功的属性组可用于判定资源类型和文件大小；可选属性（例如修改时间）单独返回 404 不影响扫描。单次响应上限 64 MiB、200 万个 XML 节点。
  - `href` 支持同源绝对 URL 和绝对路径，按配置的服务目录解码一次。路径重复、越出本层或无法无损解码时整次扫描失败，不静默跳过该条目。
- 原子契约：条件 PUT `If-None-Match: *` 建立写锁；MOVE `Overwrite: F` 发布时拒绝覆盖目标。
- 状态：**已实现并通过本地真实 HTTP 验收**，覆盖认证、嵌套 MKCOL、备份/恢复/导入、双向编辑与删除；具体商业 WebDAV 服务仍未账号联调，不能假设所有服务器都遵守条件写。

## 夸克网盘（非官方，Cookie）

- 基址：`https://drive-pc.quark.cn/1/clouddrive`
- 认证：请求头 `Cookie`（完整复制浏览器登录态）；固定 query `pr=ucpro&fr=pc`
- 列表：`GET /file/sort`（分页，`_fetch_total`）；路径逐段解析成 `fid`
- 建目录：`POST /file`；删除/移动：`POST /file/delete`、`/file/move` + `GET /task` 轮询
- 上传：`/file/upload/pre` → `/file/update/hash` → `/file/upload/auth` → OSS `PUT` → `/file/upload/finish`
- 下载：`POST /file/download` 取直链
- 限制：**>5MiB 返回 Unsupported**（OSS 分片未实现）；无 `copy`；无容量查询
- 风险：Cookie 失效通常表现为 403，已被映射为「需要重新登录」

## 迅雷云盘（非官方，Refresh Token）

- 基址：`https://api-pan.xunlei.com/drive/v1`
- 认证：`Authorization: Bearer <access_token>`，由 refresh token 换取
  （`POST https://xluser-ssl.xunlei.com/v1/auth/token`，需要抓包得到的 `client_id` / `client_secret`）
- 路径 → `parent_id`，目录列表 `GET /files?parent_id=...` 自动翻页
- 上传：`POST /files`（`UPLOAD_TYPE_RESUMABLE`）→ 按返回的 `upload_params.endpoint` PUT → 回查大小
- 下载：`GET /files/{id}` 取 `web_content_link`，直链请求**不带** Authorization（避免破坏预签名）
- 限制：无 `copy`；无容量查询；分片续传未实现（中断后整文件重传）
- 注意：迅雷对频繁调用有封号风险；旋转后的 token 通过共享 CredentialWriter 持久化，不再只保留在进程内。账号连通性和真实续期仍需联调。

## 联通云盘（非官方，Token）

- 入口：`POST https://panservice.mail.wo.cn/{channel}/dispatcher`（文件用 `wohome`，刷新用 `api-user`）
- 信封：`header{key,resTime,reqSeq,channel,version,sign}` + `body{param,secret:true}`
  - `sign = md5(key + resTime + reqSeq + channel + version)`
  - `param` = AES-128-CBC + PKCS7，key 取 access_token 前 16 字节，IV `wNSOYIB1k1DjY5lA`，再 base64
  - 响应 `RSP.DATA` 可能是加密字符串，需要先去引号再解密
- 方法名：`QueryAllFiles` / `CreateDirectory` / `RenameFileOrDirectory` / `MoveFile` /
  `DeleteFile` / `GetDownloadUrlV2` / `upload2C`
- 上传：`https://tjupload.pan.wo.cn/openapi/client/upload2C`，8MiB 分片 multipart
- 检查点：创建会话和每次确认分片后交给 runtime/index 持久化；刷新后的凭据也持久化。
- 列表：服务端忽略 `pageNum` 导致整页重复时返回不完整错误（不当作已到末尾）；按名查找也不会据此断定目标不存在。
- 限制：无 `copy`；无容量查询；`createTime` 按 UTC+8 解释
- 取 token：官方 App 扫码/短信工具生成 access_token（+ refresh_token），**网页端登录会踢掉挂载**

## Google Drive（官方 OAuth2）

- API：`https://www.googleapis.com/drive/v3`；上传 `.../upload/drive/v3`
- 认证：Bearer access_token；`POST https://oauth2.googleapis.com/token` 刷新
- 路径 → 文件夹 ID（逐段 `files.list` 查询，缓存目录 ID）；根默认 `root`
- 上传：`uploadType=resumable`，8MiB 分片 `Content-Range`，308 继续，中断后按 `ResumeState` 续传
- 会话创建/确认分片后持久化检查点；刷新后的 access/refresh token 通过共享凭据存储落盘。
- 其他：服务端 `copy`；`delete` 文件夹需先递归清空；容量查询 `about?fields=storageQuota`
- 列表：翻页中途 404 或其它失败、`nextPageToken` 重复/循环、达到条目上限都会返回错误，不返回已收到的部分条目。
- 限制：**图形化 OAuth 登录未接入**，目前需要在「添加网盘」里粘贴 access/refresh token
  （client_id/secret 来自 Google Cloud 的「桌面应用」凭据）

---

## 同步能力与执行会话

- WebDAV/内存提供方实现原子创建和不覆盖 MOVE；其它提供方不伪造这些能力。
- Google/夸克/迅雷/联通参与同步时需 `exclusive_access`，即调用者保证没有并发外部写入；没有此确认会明确拒绝。它不是跨设备分布式锁。
- 上传接收通用 `ByteSource`，而不是要求本地路径；稳定暂存由引擎负责。
- 每次操作重新读取持久化凭据、创建 provider 会话，HTTP 连接池共享。账户锁覆盖凭据刷新与文件操作，防止多个宿主丢失旋转后的 token。
- `on_checkpoint` 错误必须停止上传，不能吞掉持久化失败继续发送下一片。断点的修订/目标/大小/mtime/偏移校验由备份引擎负责。
- 同步引擎目前不复用备份分片断点表，依靠持久化操作日志和暂存内容重试发布；大文件重试可能重新上传整个暂存对象。

---

## 添加网盘需要填什么

`mysync provider schema <kind>` 会直接打印（桌面端表单也由同一份 `FieldSpec` 生成）：

| kind | 凭据字段（secret） | 其它字段（extra） |
|---|---|---|
| `webdav` | username, password | endpoint |
| `quark` | cookie | root_fid（默认 0） |
| `xunlei` | refresh_token, client_id, client_secret | root_folder_id |
| `wopan` | access_token, refresh_token | family_id, root_folder_id |
| `google` | client_id, client_secret, access_token, refresh_token | root_folder_id, client_id |

## 接入新网盘的检查清单

- [ ] 认证方式能自动续期吗？不能的话，过期后如何提示用户？
- [ ] 是 ID 型还是路径型？ID 型的缓存失效策略是什么？
- [ ] `create_dir` / `delete` 是否幂等？
- [ ] 同名文件的行为是覆盖、报错还是自动改名？适配器必须收敛成一种语义。
- [ ] 单文件上限、单次请求上限、分片大小是多少？
- [ ] 限流返回什么状态码/错误码？重试策略是否安全？
- [ ] 上传成功后能否回读校验大小？
- [ ] 能否回读并校验完整内容哈希？是否会静默改名/转码/截断？
- [ ] 断点续传的会话多久过期？
- [ ] 会话创建、确认分片、过期重建时是否持久化检查点，并正确处理存储错误？
- [ ] 旋转的凭据是否持久化，多个宿主是否读取最新凭据？
- [ ] 是否支持服务端移动/复制（决定历史版本归档的成本）？
- [ ] 是否真的支持原子 create-if-absent 和 no-clobber move？不支持时必须保留默认 Unsupported，不能用 stat + write 冒充。
- [ ] 接口是官方的，还是逆向的？后者必须在 UI 上标注。
