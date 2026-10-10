plugins {
    id("com.android.library")
    kotlin("android")
}

group = rootProject.group
version = rootProject.extra["moqcastVersion"] as String

android {
    namespace = "com.moqcast.sdk"
    compileSdk = 35
    ndkVersion = "23.2.8568313"

    defaultConfig {
        minSdk = 26
        ndk { abiFilters += listOf("arm64-v8a") }
        consumerProguardFiles("consumer-rules.pro")
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    kotlinOptions { jvmTarget = "17" }

    externalNativeBuild {
        cmake {
            path = file("src/main/cpp/CMakeLists.txt")
            version = "3.22.1"
        }
    }
}

tasks.named("preBuild") {
    dependsOn(rootProject.tasks.named("buildAndroidNative"))
}

dependencies {
    testImplementation("junit:junit:4.13.2")
}
