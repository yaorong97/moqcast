plugins {
    id("com.android.application") version "8.5.2" apply false
    id("com.android.library") version "8.5.2" apply false
    id("org.jetbrains.kotlin.android") version "2.0.21" apply false
}

fun workspaceVersion(): String {
    val cargoToml = rootDir.resolve("../../Cargo.toml").normalize()
    var inWorkspacePackage = false
    cargoToml.forEachLine { rawLine ->
        val line = rawLine.trim()
        when {
            line == "[workspace.package]" -> inWorkspacePackage = true
            line.startsWith("[") -> inWorkspacePackage = false
            inWorkspacePackage && line.startsWith("version") -> {
                return line.substringAfter("=")
                    .trim()
                    .removeSurrounding("\"")
            }
        }
    }
    error("workspace.package.version is missing from ${cargoToml.path}")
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

allprojects {
    group = "com.moqcast"
    version = moqcastVersion

    extra["moqcastVersion"] = moqcastVersion
    extra["moqcastVersionCode"] = androidVersionCode(moqcastVersion)
}
