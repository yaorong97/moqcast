plugins {
    id("com.android.application") version "8.5.2" apply false
    id("com.android.library") version "8.5.2" apply false
    id("org.jetbrains.kotlin.android") version "2.0.21" apply false
}

val repoRoot = rootDir.resolve("../..").normalize()

fun workspaceVersion(): String {
    val cargoToml = repoRoot.resolve("Cargo.toml")
    var inWorkspacePackage = false
    val version = cargoToml.useLines { lines ->
        lines.firstNotNullOfOrNull { rawLine ->
            val line = rawLine.trim()
            when {
                line == "[workspace.package]" -> {
                    inWorkspacePackage = true
                    null
                }
                line.startsWith("[") -> {
                    inWorkspacePackage = false
                    null
                }
                inWorkspacePackage && line.startsWith("version") -> {
                    line.substringAfter("=")
                        .trim()
                        .removeSurrounding("\"")
                }
                else -> null
            }
        }
    }
    return version ?: error("workspace.package.version is missing from ${cargoToml.path}")
}

fun androidVersionCode(version: String): Int {
    val parts = version.substringBefore("-").split(".")
    require(parts.size == 3) { "Android versionCode requires MAJOR.MINOR.PATCH, got $version" }
    val (major, minor, patch) = parts.map { it.toInt() }
    require(minor in 0..99 && patch in 0..99) {
        "Android versionCode encoding supports minor/patch values from 0 to 99, got $version"
    }
    return major * 10_000 + minor * 100 + patch
}

val moqcastVersion = workspaceVersion()

tasks.register<Exec>("buildAndroidNative") {
    description = "Builds the Rust Android FFI library used by the Android SDK."
    group = "build"
    workingDir = repoRoot
    commandLine("bash", repoRoot.resolve("scripts/android/build-native.sh").path)
    inputs.file(repoRoot.resolve("Cargo.toml"))
    inputs.file(repoRoot.resolve("Cargo.lock"))
    inputs.dir(repoRoot.resolve("apps/android/native/src"))
    inputs.dir(repoRoot.resolve("crates/moqcast-client/src"))
    inputs.dir(repoRoot.resolve("crates/moqcast-core/src"))
    outputs.file(rootDir.resolve("sdk/src/main/jniLibs/arm64-v8a/libmoqcast_android_ffi.so"))
}

allprojects {
    group = "com.moqcast"
    version = moqcastVersion

    extra["moqcastVersion"] = moqcastVersion
    extra["moqcastVersionCode"] = androidVersionCode(moqcastVersion)
}
