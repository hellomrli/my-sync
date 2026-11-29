plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
    id("org.jetbrains.kotlin.plugin.compose")
}

val supportedAbis = listOf("arm64-v8a", "armeabi-v7a", "x86_64")
val nativeAbis = providers.gradleProperty("mysyncAbis")
    .map { value -> value.split(',').map(String::trim).distinct() }
    .getOrElse(supportedAbis)
require(nativeAbis.isNotEmpty() && nativeAbis.all { it in supportedAbis }) {
    "mysyncAbis must contain supported, comma-separated ABIs: $supportedAbis"
}

android {
    namespace = "app.mysync"
    compileSdk = 35

    defaultConfig {
        applicationId = "app.mysync"
        minSdk = 26
        targetSdk = 35
        versionCode = 3
        versionName = "0.2.0-beta.2"

        ndk {
            // 与 cargo-ndk 产出的 ABI 保持一致
            abiFilters += nativeAbis
        }
    }

    buildTypes {
        release {
            isMinifyEnabled = false
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    kotlinOptions {
        jvmTarget = "17"
    }
    buildFeatures {
        compose = true
    }
    packaging {
        jniLibs {
            useLegacyPackaging = true
        }
    }
}

val verifyNativeLibraries by tasks.registering {
    doLast {
        val missing = nativeAbis.filter { !file("src/main/jniLibs/$it/libmysync_ffi.so").isFile }
        check(missing.isEmpty()) {
            "Missing MySync JNI libraries for $missing. Build them with cargo-ndk first, " +
                "or select only built ABIs with -PmysyncAbis=arm64-v8a."
        }
    }
}
tasks.named("preBuild") { dependsOn(verifyNativeLibraries) }

dependencies {
    implementation(platform("androidx.compose:compose-bom:2024.12.01"))
    implementation("androidx.compose.ui:ui")
    implementation("androidx.compose.material3:material3")
    implementation("androidx.compose.material:material-icons-extended")
    implementation("androidx.activity:activity-compose:1.9.3")
    implementation("androidx.core:core-ktx:1.13.1")
    implementation("androidx.lifecycle:lifecycle-viewmodel-compose:2.8.7")
    implementation("androidx.work:work-runtime-ktx:2.10.0")
    implementation("androidx.documentfile:documentfile:1.0.1")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.9.0")
}
