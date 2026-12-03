import Foundation
import SystemConfiguration

/// Where in the bucket a source folder's files are stored.
///
/// Each source folder gets its own prefix, `<computer>/<folder>`, so that backing up a second folder (or a second
/// Mac) into the same bucket can't overwrite the first one's files. The prefix is chosen once, the first time a
/// folder is backed up, and stored in the database so later runs keep using it even if the Mac is renamed.
///
/// Folders that IceVault already backed up before prefixes existed keep the empty prefix, so their files stay
/// where they are at the top level of the bucket and existing restore paths keep working.
enum SourceKeyPrefix {
    /// How to lay out a source folder that has no prefix yet.
    enum NewSourceLayout: Sendable {
        /// `<computer>/<folder>/<relative path>`. The default.
        case perSourceFolder
        /// `<relative path>` at the top level of the bucket, as IceVault did before prefixes.
        case bucketRoot
    }

    static let fallbackComputerName = "Mac"
    static let fallbackFolderName = "Source"

    /// The Mac's name as shown in System Settings > General > Sharing.
    static func currentComputerName() -> String {
        if let name = SCDynamicStoreCopyComputerName(nil, nil) as String?,
           !name.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            return name
        }
        let hostName = ProcessInfo.processInfo.hostName
        if hostName.hasSuffix(".local") {
            return String(hostName.dropLast(".local".count))
        }
        return hostName
    }

    /// The preferred prefix for a new source, before any uniqueness suffix.
    static func baseComponents(sourceRoot: String, computerName: String) -> (computer: String, folder: String) {
        let folderName = URL(fileURLWithPath: sourceRoot, isDirectory: true).lastPathComponent
        let computer = sanitizedComponent(computerName, fallback: fallbackComputerName)
        let folder = sanitizedComponent(folderName == "/" ? "" : folderName, fallback: fallbackFolderName)
        return (computer, folder)
    }

    /// Candidate prefix number `attempt` (from 1) for a new source: `Mac/Documents`, `Mac/Documents-2`, ...
    static func candidate(sourceRoot: String, computerName: String, attempt: Int) -> String {
        let base = baseComponents(sourceRoot: sourceRoot, computerName: computerName)
        return attempt <= 1 ? "\(base.computer)/\(base.folder)" : "\(base.computer)/\(base.folder)-\(attempt)"
    }

    /// Turns a name into a single, shell-friendly key component: letters (any script), digits, `.`, `_` and `-`.
    /// Anything else, including `/` and spaces, becomes `-`.
    static func sanitizedComponent(_ value: String, fallback: String) -> String {
        var result = ""
        var lastWasDash = false
        for scalar in value.unicodeScalars {
            let isAllowed = CharacterSet.alphanumerics.contains(scalar) || scalar == "." || scalar == "_"
            if isAllowed {
                result.unicodeScalars.append(scalar)
                lastWasDash = false
            } else if !lastWasDash {
                result.append("-")
                lastWasDash = true
            }
        }
        let trimmed = result.trimmingCharacters(in: CharacterSet(charactersIn: "-."))
        return trimmed.isEmpty ? fallback : trimmed
    }

    /// The S3 key for a file, given its source's prefix and its path relative to the source folder.
    static func objectKey(prefix: String, relativePath: String) -> String {
        let normalizedPath = relativePath
            .replacingOccurrences(of: "\\", with: "/")
            .trimmingCharacters(in: CharacterSet(charactersIn: "/"))
        let normalizedPrefix = prefix.trimmingCharacters(in: CharacterSet(charactersIn: "/"))
        return normalizedPrefix.isEmpty ? normalizedPath : "\(normalizedPrefix)/\(normalizedPath)"
    }
}
