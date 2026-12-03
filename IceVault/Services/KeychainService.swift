import Foundation
import KeychainAccess

protocol KeychainStore {
    func set(_ value: String, key: String) throws
    func get(_ key: String) throws -> String?
    func remove(_ key: String) throws
}

private struct SystemKeychainStore: KeychainStore {
    private let keychain: Keychain

    init(service: String) {
        self.keychain = Keychain(service: service)
            .accessibility(.whenUnlocked)
    }

    func set(_ value: String, key: String) throws {
        try keychain.set(value, key: key)
    }

    func get(_ key: String) throws -> String? {
        try keychain.get(key)
    }

    func remove(_ key: String) throws {
        try keychain.remove(key)
    }
}

struct AWSCredentials: Equatable, Sendable {
    let accessKey: String
    let secretKey: String
    let sessionToken: String?
    let expiration: Date?

    init(
        accessKey: String,
        secretKey: String,
        sessionToken: String? = nil,
        expiration: Date? = nil
    ) {
        self.accessKey = accessKey
        self.secretKey = secretKey
        self.sessionToken = sessionToken
        self.expiration = expiration
    }
}

enum KeychainServiceError: LocalizedError, Equatable {
    case incompleteCredentials
    case keychainLocked
    case keychainUnavailable(String)

    var errorDescription: String? {
        switch self {
        case .incompleteCredentials:
            return "Both AWS access key and secret key are required."
        case .keychainLocked:
            return "Couldn't read the AWS keys because the macOS Keychain is locked. Log in to the Mac (or unlock the login keychain in Keychain Access) and run the backup again; scheduled backups will retry on their next run."
        case .keychainUnavailable(let reason):
            return "Couldn't read the AWS keys from the macOS Keychain (\(reason)). Open IceVault Settings and save the keys again."
        }
    }

    /// True when the Keychain itself couldn't be read, as opposed to keys that are missing or incomplete.
    var isKeychainAccessFailure: Bool {
        switch self {
        case .keychainLocked, .keychainUnavailable:
            return true
        case .incompleteCredentials:
            return false
        }
    }
}

final class KeychainService {
    private enum Keys {
        static let accessKey = "aws.access_key"
        static let secretKey = "aws.secret_key"
    }

    private let keychain: any KeychainStore

    init(service: String = KeychainService.defaultServiceName, keychain: (any KeychainStore)? = nil) {
        if let keychain {
            self.keychain = keychain
        } else {
            self.keychain = SystemKeychainStore(service: service)
        }
    }

    func save(accessKey: String, secretKey: String) throws {
        let trimmedAccessKey = accessKey.trimmingCharacters(in: .whitespacesAndNewlines)
        let trimmedSecretKey = secretKey.trimmingCharacters(in: .whitespacesAndNewlines)

        guard !trimmedAccessKey.isEmpty, !trimmedSecretKey.isEmpty else {
            throw KeychainServiceError.incompleteCredentials
        }

        try keychain.set(trimmedAccessKey, key: Keys.accessKey)
        try keychain.set(trimmedSecretKey, key: Keys.secretKey)
    }

    func loadCredentials() throws -> AWSCredentials? {
        let accessKey = try read(Keys.accessKey)?.trimmingCharacters(in: .whitespacesAndNewlines)
        let secretKey = try read(Keys.secretKey)?.trimmingCharacters(in: .whitespacesAndNewlines)

        let normalizedAccessKey = accessKey ?? ""
        let normalizedSecretKey = secretKey ?? ""

        if normalizedAccessKey.isEmpty && normalizedSecretKey.isEmpty {
            return nil
        }

        guard !normalizedAccessKey.isEmpty, !normalizedSecretKey.isEmpty else {
            throw KeychainServiceError.incompleteCredentials
        }

        return AWSCredentials(
            accessKey: normalizedAccessKey,
            secretKey: normalizedSecretKey
        )
    }

    /// Reads one value, turning Keychain status errors into errors that say what went wrong.
    /// A locked Keychain (for example, a scheduled run while the login keychain is locked) reports
    /// `errSecInteractionNotAllowed`, which must not look like "no credentials saved".
    private func read(_ key: String) throws -> String? {
        do {
            return try keychain.get(key)
        } catch let status as Status {
            throw Self.accessError(for: status)
        }
    }

    static func accessError(for status: Status) -> KeychainServiceError {
        switch status {
        case .interactionNotAllowed:
            return .keychainLocked
        default:
            return .keychainUnavailable("\(status.description), OSStatus \(status.rawValue)")
        }
    }

    func deleteCredentials() throws {
        try keychain.remove(Keys.accessKey)
        try keychain.remove(Keys.secretKey)
    }

    static var defaultServiceName: String {
        if let bundleIdentifier = Bundle.main.bundleIdentifier, !bundleIdentifier.isEmpty {
            return "\(bundleIdentifier).credentials"
        }
        return "com.icevault.credentials"
    }
}
