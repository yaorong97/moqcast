plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
}

android {
    namespace = "com.moqcast.app"
    compileSdk = 35
    ndkVersion = "23.2.8568313"

    defaultConfig {
        applicationId = "com.moqcast.app"
        minSdk = 26
        targetSdk = 35
        versionCode = rootProject.extra["moqcastVersionCode"] as Int
        versionName = rootProject.extra["moqcastVersion"] as String
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    kotlinOptions { jvmTarget = "17" }
}

dependencies {
    implementation(project(":moqcast-sdk"))
    implementation("androidx.core:core-ktx:1.13.1")
    implementation("androidx.activity:activity:1.0.0")
    val cameraX = "1.4.2"
    implementation("androidx.camera:camera-camera2:$cameraX")
    implementation("androidx.camera:camera-lifecycle:$cameraX")
    implementation("androidx.camera:camera-view:$cameraX")
    implementation("androidx.camera:camera-core:$cameraX")
}
