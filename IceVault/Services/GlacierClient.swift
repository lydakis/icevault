import AWSS3
import AWSSDKIdentity
import CryptoKit
import protocol ClientRuntime.HTTPError
import Foundation
import Smithy

enum CredentialSource: Equatable, Sendable {
    case keychain
    case sso(profileName: String)
    case awsCLI
    case environment

    var displayLabel: String {
        switch self {
        case .keychain:
            return "Keychain"
        case .sso(let profileName):
            return "SSO Profile (\(profileName))"
        case .awsCLI:
            return "~/.aws/credentials"
        case .environment:
            return "Environment variables"
        }
    }

    var settingsDescription: String {
        switch self {
        case .keychain:
            return "Using credentials from Keychain."
        case .sso(let profileName):
            return "Using temporary credentials from SSO profile '\(profileName)'."
        case .awsCLI:
            return "Using credentials from ~/.aws/credentials."
        case .environment:
            return "Using credentials from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY."
        }
    }
}

enum RemoteObjectValidationResult: Equatable, Sendable {
    case valid
    case missing
    case mismatch
    case inaccessible
}

struct SSOProfileConfiguration: Equatable, Sendable {
    let profileName: String
    let startURL: String
    let accountID: String
    let roleName: String
    let ssoRegion: String
    let region: String?
}

enum SSOTokenStatus: Equatable, Sendable {
    case missingProfile
    case missingToken
    case expired(expiresAt: Date)
    case valid(expiresAt: Date)
}

struct ResolvedCredentials: Equatable, Sendable {
    let credentials: AWSCredentials
    let region: String?
    let credentialSource: CredentialSource
    let expiration: Date?
}

enum GlacierClientError: LocalizedError {
    case invalidCredentials
    case invalidRegion(String)
    case invalidBucket
    case invalidObjectKey
    case fileNotFound(String)
    case unreadableFile(String)
    case unsupportedStorageClass(String)
    case missingMultipartUploadID
    case missingMultipartETag(partNumber: Int)
    case incompleteFileRead(expectedBytes: Int64, actualBytes: Int64)
    case fileChangedDuringUpload(String)
    case s3OperationFailed(operation: String, underlying: Error)

    var errorDescription: String? {
        switch self {
        case .invalidCredentials:
            return "AWS credentials are missing."
        case .invalidRegion(let region):
            return "AWS region is invalid: \(region)"
        case .invalidBucket:
            return "S3 bucket is required."
        case .invalidObjectKey:
            return "S3 object key is required."
        case .fileNotFound(let path):
            return "Local file not found: \(path)"
        case .unreadableFile(let path):
            return "Unable to read local file: \(path)"
        case .unsupportedStorageClass(let value):
            return "Unsupported S3 storage class: \(value)"
        case .missingMultipartUploadID:
            return "S3 did not return a multipart upload ID."
        case .missingMultipartETag(let partNumber):
            return "S3 did not return an ETag for uploaded part \(partNumber)."
        case .incompleteFileRead(let expectedBytes, let actualBytes):
            return "Read \(actualBytes) bytes but expected \(expectedBytes) bytes."
        case .fileChangedDuringUpload(let path):
            return "\(path) changed while it was being backed up. It will be uploaded again."
        case .s3OperationFailed(let operation, let underlying):
            return "S3 \(operation) failed: \(underlying.localizedDescription)"
        }
    }
}

protocol GlacierS3Client {
    func createMultipartUpload(input: CreateMultipartUploadInput) async throws -> CreateMultipartUploadOutput
    func uploadPart(input: UploadPartInput) async throws -> UploadPartOutput
    func completeMultipartUpload(input: CompleteMultipartUploadInput) async throws -> CompleteMultipartUploadOutput
    func abortMultipartUpload(input: AbortMultipartUploadInput) async throws -> AbortMultipartUploadOutput
    func listParts(input: ListPartsInput) async throws -> ListPartsOutput
    func putObject(input: PutObjectInput) async throws -> PutObjectOutput
    func headObject(input: HeadObjectInput) async throws -> HeadObjectOutput
    func headBucket(input: HeadBucketInput) async throws -> HeadBucketOutput
    func getBucketVersioning(input: GetBucketVersioningInput) async throws -> GetBucketVersioningOutput
    func listObjectsV2(input: ListObjectsV2Input) async throws -> ListObjectsV2Output
}

extension GlacierS3Client {
    func headObject(input: HeadObjectInput) async throws -> HeadObjectOutput {
        HeadObjectOutput()
    }

    /// Test doubles default to a versioned bucket; `S3Client` provides the real implementation.
    func getBucketVersioning(input: GetBucketVersioningInput) async throws -> GetBucketVersioningOutput {
        GetBucketVersioningOutput(status: .enabled)
    }

    /// Test doubles default to an empty bucket; `S3Client` provides the real implementation.
    func listObjectsV2(input: ListObjectsV2Input) async throws -> ListObjectsV2Output {
        ListObjectsV2Output(keyCount: 0)
    }
}

/// Whether S3 keeps old copies of objects when they are overwritten.
enum BucketVersioningState: Equatable, Sendable {
    case enabled
    case suspended
    /// Versioning has never been turned on for this bucket.
    case disabled
}

extension S3Client: GlacierS3Client {}

private actor MultipartMemoryLimiter {
    private let totalBytes: Int64
    private var availableBytes: Int64
    private var nextWaiterID: UInt64 = 0
    private var waiters: [UInt64: CheckedContinuation<Void, Never>] = [:]

    init(totalBytes: Int64) {
        let normalizedTotalBytes = max(totalBytes, 1)
        self.totalBytes = normalizedTotalBytes
        availableBytes = normalizedTotalBytes
    }

    func reserve(bytes: Int64) async throws {
        let normalizedBytes = min(max(bytes, 1), totalBytes)
        while true {
            try Task.checkCancellation()
            if availableBytes >= normalizedBytes {
                availableBytes -= normalizedBytes
                return
            }

            let waiterID = nextWaiterID
            nextWaiterID += 1

            await withTaskCancellationHandler(
                operation: {
                    await withCheckedContinuation { continuation in
                        waiters[waiterID] = continuation
                    }
                },
                onCancel: {
                    Task {
                        await self.cancelWaiter(id: waiterID)
                    }
                }
            )
        }
    }

    func release(bytes: Int64) {
        let normalizedBytes = min(max(bytes, 1), totalBytes)
        availableBytes = min(totalBytes, availableBytes + normalizedBytes)
        resumeAllWaiters()
    }

    private func cancelWaiter(id: UInt64) {
        guard let continuation = waiters.removeValue(forKey: id) else {
            return
        }
        continuation.resume()
    }

    private func resumeAllWaiters() {
        guard !waiters.isEmpty else {
            return
        }

        let continuations = waiters.values
        waiters.removeAll(keepingCapacity: true)
        for continuation in continuations {
            continuation.resume()
        }
    }
}

/// Thread-safety invariant: stored dependencies are immutable after initialization and
/// per-upload mutable state is scoped to local values inside async functions.
final class GlacierClient: @unchecked Sendable {
    static let multipartThresholdBytes: Int64 = 100 * 1024 * 1024
    static let sha256MetadataKey = "icevault-sha256"
    private static let defaultPartSizeBytes: Int = 8 * 1024 * 1024
    private static let minimumPartSizeBytes: Int = 5 * 1024 * 1024
    private static let minimumBufferedMultipartBytes: Int64 = 64 * 1024 * 1024
    private static let maximumBufferedMultipartBytes: Int64 = 512 * 1024 * 1024
    private static let bufferedMultipartBudgetDivisor: UInt64 = 32
    private static let bufferedMultipartBudgetOverrideEnvironmentKey = "ICEVAULT_MULTIPART_MEMORY_BUDGET_MB"
    private static let maxS3Retries = 3
    private static let retryBackoffSeconds: [UInt64] = [2, 8, 32]

    private let s3Client: any GlacierS3Client
    private let fileManager: FileManager
    private let database: DatabaseService?
    private let multipartThreshold: Int64
    private let multipartBufferedBytesBudget: Int64
    private let multipartMemoryLimiter: MultipartMemoryLimiter

    init(
        accessKey: String,
        secretKey: String,
        sessionToken: String? = nil,
        region: String,
        fileManager: FileManager = .default,
        database: DatabaseService? = nil,
        multipartThreshold: Int64 = GlacierClient.multipartThresholdBytes,
        multipartBufferedBytesBudget: Int64? = nil
    ) throws {
        let trimmedAccessKey = accessKey.trimmingCharacters(in: .whitespacesAndNewlines)
        let trimmedSecretKey = secretKey.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedAccessKey.isEmpty, !trimmedSecretKey.isEmpty else {
            throw GlacierClientError.invalidCredentials
        }

        let trimmedRegion = region.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedRegion.isEmpty else {
            throw GlacierClientError.invalidRegion(region)
        }

        let credentialIdentity = AWSCredentialIdentity(
            accessKey: trimmedAccessKey,
            secret: trimmedSecretKey,
            sessionToken: Self.trimmed(sessionToken).isEmpty ? nil : Self.trimmed(sessionToken)
        )
        let config = try S3Client.S3ClientConfig(
            awsCredentialIdentityResolver: StaticAWSCredentialIdentityResolver(credentialIdentity),
            region: trimmedRegion
        )

        let resolvedMultipartBufferedBytesBudget = Self.normalizedMultipartBufferedBytesBudget(
            multipartBufferedBytesBudget ?? Self.resolvedBufferedMultipartBytes()
        )
        self.s3Client = S3Client(config: config)
        self.fileManager = fileManager
        self.database = database
        self.multipartThreshold = multipartThreshold
        self.multipartBufferedBytesBudget = resolvedMultipartBufferedBytesBudget
        multipartMemoryLimiter = MultipartMemoryLimiter(totalBytes: resolvedMultipartBufferedBytesBudget)
    }

    init(
        s3Client: any GlacierS3Client,
        fileManager: FileManager = .default,
        database: DatabaseService? = nil,
        multipartThreshold: Int64 = GlacierClient.multipartThresholdBytes,
        multipartBufferedBytesBudget: Int64? = nil
    ) {
        let resolvedMultipartBufferedBytesBudget = Self.normalizedMultipartBufferedBytesBudget(
            multipartBufferedBytesBudget ?? Self.resolvedBufferedMultipartBytes()
        )
        self.s3Client = s3Client
        self.fileManager = fileManager
        self.database = database
        self.multipartThreshold = multipartThreshold
        self.multipartBufferedBytesBudget = resolvedMultipartBufferedBytesBudget
        multipartMemoryLimiter = MultipartMemoryLimiter(totalBytes: resolvedMultipartBufferedBytesBudget)
    }

    static func resolveCredentials(
        keychainCredentials: AWSCredentials?,
        authMethod: AppState.Settings.AuthenticationMethod,
        ssoProfileName: String?,
        preferredRegion: String?,
        environment: [String: String] = ProcessInfo.processInfo.environment,
        fileManager: FileManager = .default
    ) -> ResolvedCredentials? {
        if let normalizedKeychainCredentials = normalized(credentials: keychainCredentials) {
            return ResolvedCredentials(
                credentials: normalizedKeychainCredentials,
                region: resolveRegion(
                    preferredRegion: preferredRegion,
                    authMethod: authMethod,
                    ssoProfileName: ssoProfileName,
                    environment: environment,
                    fileManager: fileManager
                ),
                credentialSource: .keychain,
                expiration: normalizedKeychainCredentials.expiration
            )
        }

        if authMethod == .ssoProfile,
           let normalizedProfileName = normalizedProfileName(ssoProfileName),
           let ssoCredentials = credentialsFromSSOProfile(
               profileName: normalizedProfileName,
               environment: environment,
               fileManager: fileManager
           )
        {
            return ResolvedCredentials(
                credentials: ssoCredentials,
                region: resolveRegion(
                    preferredRegion: preferredRegion,
                    authMethod: authMethod,
                    ssoProfileName: normalizedProfileName,
                    environment: environment,
                    fileManager: fileManager
                ),
                credentialSource: .sso(profileName: normalizedProfileName),
                expiration: ssoCredentials.expiration
            )
        }

        if let awsCLICredentials = credentialsFromAWSCLI(fileManager: fileManager) {
            return ResolvedCredentials(
                credentials: awsCLICredentials,
                region: resolveRegion(
                    preferredRegion: preferredRegion,
                    authMethod: authMethod,
                    ssoProfileName: ssoProfileName,
                    environment: environment,
                    fileManager: fileManager
                ),
                credentialSource: .awsCLI,
                expiration: awsCLICredentials.expiration
            )
        }

        if let environmentCredentials = credentialsFromEnvironment(environment) {
            return ResolvedCredentials(
                credentials: environmentCredentials,
                region: resolveRegion(
                    preferredRegion: preferredRegion,
                    authMethod: authMethod,
                    ssoProfileName: ssoProfileName,
                    environment: environment,
                    fileManager: fileManager
                ),
                credentialSource: .environment,
                expiration: environmentCredentials.expiration
            )
        }

        return nil
    }

    static func ssoProfile(named profileName: String, fileManager: FileManager = .default) -> SSOProfileConfiguration? {
        let normalizedProfileName = normalizedProfileName(profileName)
        guard let normalizedProfileName else {
            return nil
        }

        let configURL = awsDirectoryURL(fileManager: fileManager).appendingPathComponent("config")
        let sections = parseINI(from: configURL, fileManager: fileManager)
        guard let profileSection = profileSection(named: normalizedProfileName, in: sections) else {
            return nil
        }

        let accountID = trimmed(profileSection["sso_account_id"])
        let roleName = trimmed(profileSection["sso_role_name"])
        let profileStartURL = trimmed(profileSection["sso_start_url"])
        let profileSSORegion = trimmed(profileSection["sso_region"])
        let linkedSessionName = trimmed(profileSection["sso_session"])
        let linkedSessionSection: [String: String]
        if linkedSessionName.isEmpty {
            linkedSessionSection = [:]
        } else {
            linkedSessionSection = ssoSessionSection(named: linkedSessionName, in: sections) ?? [:]
        }

        let startURL = profileStartURL.isEmpty
            ? trimmed(linkedSessionSection["sso_start_url"])
            : profileStartURL
        let ssoRegion = profileSSORegion.isEmpty
            ? trimmed(linkedSessionSection["sso_region"])
            : profileSSORegion

        guard !startURL.isEmpty, !accountID.isEmpty, !roleName.isEmpty, !ssoRegion.isEmpty else {
            return nil
        }

        let regionValue = trimmed(profileSection["region"])
        return SSOProfileConfiguration(
            profileName: normalizedProfileName,
            startURL: startURL,
            accountID: accountID,
            roleName: roleName,
            ssoRegion: ssoRegion,
            region: regionValue.isEmpty ? nil : regionValue
        )
    }

    static func ssoTokenStatus(
        profileName: String,
        fileManager: FileManager = .default,
        now: Date = Date()
    ) -> SSOTokenStatus {
        guard let profile = ssoProfile(named: profileName, fileManager: fileManager) else {
            return .missingProfile
        }

        guard let token = validTokenCacheEntry(
            matchingStartURL: profile.startURL,
            fileManager: fileManager
        ) else {
            return .missingToken
        }

        if token.expiresAt <= now {
            return .expired(expiresAt: token.expiresAt)
        }

        return .valid(expiresAt: token.expiresAt)
    }

    static func credentialsFromAWSCLI(fileManager: FileManager = .default) -> AWSCredentials? {
        let credentialsURL = awsDirectoryURL(fileManager: fileManager).appendingPathComponent("credentials")
        guard let defaultProfile = parseDefaultProfile(from: credentialsURL, fileManager: fileManager) else {
            return nil
        }

        let accessKey = trimmed(defaultProfile["aws_access_key_id"])
        let secretKey = trimmed(defaultProfile["aws_secret_access_key"])
        guard !accessKey.isEmpty, !secretKey.isEmpty else {
            return nil
        }

        return AWSCredentials(accessKey: accessKey, secretKey: secretKey)
    }

    static func regionFromAWSConfig(fileManager: FileManager = .default) -> String? {
        let configURL = awsDirectoryURL(fileManager: fileManager).appendingPathComponent("config")
        guard let defaultProfile = parseDefaultProfile(from: configURL, fileManager: fileManager) else {
            return nil
        }

        let region = trimmed(defaultProfile["region"])
        return region.isEmpty ? nil : region
    }

    @discardableResult
    func uploadFile(
        localPath: String,
        bucket: String,
        key: String,
        storageClass: String = FileRecord.deepArchiveStorageClass,
        fileRecordId: Int64? = nil,
        multipartPartConcurrency: Int = 1,
        onProgress: ((Int64) async -> Void)? = nil
    ) async throws -> String {
        try Task.checkCancellation()

        let trimmedBucket = bucket.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedBucket.isEmpty else {
            throw GlacierClientError.invalidBucket
        }

        let normalizedKey = Self.normalizedObjectKey(key)
        guard !normalizedKey.isEmpty else {
            throw GlacierClientError.invalidObjectKey
        }

        let fileURL = URL(fileURLWithPath: localPath).standardizedFileURL
        guard fileManager.fileExists(atPath: fileURL.path) else {
            throw GlacierClientError.fileNotFound(fileURL.path)
        }

        let attributes = try fileManager.attributesOfItem(atPath: fileURL.path)
        let fileSize = (attributes[.size] as? NSNumber)?.int64Value ?? 0
        let fileModifiedAt = (attributes[.modificationDate] as? Date) ?? Date.distantPast
        let fileRecord = storedFileRecord(id: fileRecordId)
        let fileSHA256 = Self.normalizedSHA256(fileRecord?.sha256).isEmpty ? nil : Self.normalizedSHA256(fileRecord?.sha256)
        let multipartResumeToken = Self.multipartResumeToken(
            fileSize: fileSize,
            modifiedAt: fileModifiedAt,
            sha256: fileSHA256
        )
        let resolvedStorageClass = try Self.resolveStorageClass(storageClass)

        if fileSize > multipartThreshold {
            // The stored hash was computed earlier. If the size no longer matches, the file changed
            // since then, and uploading it under the old hash would record the wrong checksum.
            if let fileRecord, fileRecord.fileSize != fileSize {
                markFileChanged(fileRecordID: fileRecordId, fileSize: fileSize, modifiedAt: fileModifiedAt)
                throw GlacierClientError.fileChangedDuringUpload(fileURL.path)
            }
            try await uploadMultipartFile(
                fileURL: fileURL,
                fileSize: fileSize,
                bucket: trimmedBucket,
                key: normalizedKey,
                storageClass: resolvedStorageClass,
                fileRecordID: fileRecordId,
                fileSHA256: fileSHA256,
                resumeToken: multipartResumeToken,
                modifiedAt: fileModifiedAt,
                multipartPartConcurrency: multipartPartConcurrency,
                onProgress: onProgress
            )
        } else {
            try await uploadSinglePartFile(
                fileURL: fileURL,
                bucket: trimmedBucket,
                key: normalizedKey,
                storageClass: resolvedStorageClass,
                fileRecordID: fileRecordId,
                storedSHA256: fileSHA256,
                modifiedAt: fileModifiedAt,
                onProgress: onProgress
            )
        }

        return normalizedKey
    }

    func verifyBucketAccess(bucket: String) async throws {
        let trimmedBucket = bucket.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedBucket.isEmpty else {
            throw GlacierClientError.invalidBucket
        }

        _ = try await performS3Operation("headBucket") {
            try await s3Client.headBucket(
                input: HeadBucketInput(bucket: trimmedBucket)
            )
        }
    }

    func bucketVersioningState(bucket: String) async throws -> BucketVersioningState {
        let trimmedBucket = bucket.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedBucket.isEmpty else {
            throw GlacierClientError.invalidBucket
        }

        let output = try await performS3Operation("getBucketVersioning") {
            try await s3Client.getBucketVersioning(
                input: GetBucketVersioningInput(bucket: trimmedBucket)
            )
        }

        switch output.status {
        case .some(.enabled):
            return .enabled
        case .some(.suspended):
            return .suspended
        default:
            return .disabled
        }
    }

    /// True if the bucket already has any current object at `prefix/...`, for example one uploaded by another
    /// Mac or by an older IceVault that stored files at the top level of the bucket.
    func hasObjects(underPrefix prefix: String, bucket: String) async throws -> Bool {
        let trimmedBucket = bucket.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedBucket.isEmpty else {
            throw GlacierClientError.invalidBucket
        }

        let output = try await performS3Operation("listObjectsV2") {
            try await s3Client.listObjectsV2(
                input: ListObjectsV2Input(bucket: trimmedBucket, maxKeys: 1, prefix: prefix + "/")
            )
        }
        return (output.keyCount ?? 0) > 0 || !(output.contents ?? []).isEmpty
    }

    func validateRemoteObject(
        bucket: String,
        key: String,
        expectedSize: Int64,
        expectedSHA256: String?
    ) async throws -> RemoteObjectValidationResult {
        let trimmedBucket = bucket.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedBucket.isEmpty else {
            throw GlacierClientError.invalidBucket
        }

        let normalizedKey = Self.normalizedObjectKey(key)
        guard !normalizedKey.isEmpty else {
            throw GlacierClientError.invalidObjectKey
        }

        let output: HeadObjectOutput
        do {
            output = try await performS3Operation("headObject") {
                try await s3Client.headObject(
                    input: HeadObjectInput(
                        bucket: trimmedBucket,
                        key: normalizedKey
                    )
                )
            }
        } catch {
            let underlyingError = Self.unwrapOperationError(error)
            let statusCode = Self.httpStatusCode(for: underlyingError)
            if statusCode == 404 {
                return .missing
            }
            if statusCode == 403 {
                return .inaccessible
            }
            throw error
        }

        let normalizedExpectedSize = max(expectedSize, 0)
        let remoteSize = Int64(output.contentLength ?? 0)
        if remoteSize != normalizedExpectedSize {
            return .mismatch
        }

        guard output.storageClass == .deepArchive else {
            return .mismatch
        }

        let expectedHash = Self.normalizedSHA256(expectedSHA256)
        if !expectedHash.isEmpty {
            guard
                let remoteHash = Self.sha256FromMetadata(output.metadata),
                remoteHash == expectedHash
            else {
                return .mismatch
            }
        }

        return .valid
    }

    private func uploadSinglePartFile(
        fileURL: URL,
        bucket: String,
        key: String,
        storageClass: S3ClientTypes.StorageClass,
        fileRecordID: Int64?,
        storedSHA256: String?,
        modifiedAt: Date,
        onProgress: ((Int64) async -> Void)?
    ) async throws {
        let data: Data
        do {
            // If the file changes after this point, the bytes sent no longer match the checksum below
            // and S3 rejects the upload, so it is retried instead of stored with the wrong hash.
            data = try Data(contentsOf: fileURL, options: .mappedIfSafe)
        } catch {
            throw GlacierClientError.unreadableFile(fileURL.path)
        }

        // Hash the bytes being uploaded, not the file as it was when it was scanned. S3 checks the
        // body against this SHA-256 on arrival, and the same value goes into the object's metadata.
        let digest = SHA256.hash(data: data)
        let uploadedSHA256 = digest.map { String(format: "%02x", $0) }.joined()
        if let fileRecordID, uploadedSHA256 != storedSHA256 {
            // The file changed after it was hashed. Record what is actually being uploaded; the
            // modification time from before the read makes the next scan pick up any later change.
            refreshFileRecord(
                fileRecordID: fileRecordID,
                fileSize: Int64(data.count),
                modifiedAt: modifiedAt,
                sha256: uploadedSHA256
            )
        }

        if let onProgress {
            await onProgress(0)
        }
        _ = try await performS3Operation("putObject") {
            try await s3Client.putObject(
                input: PutObjectInput(
                    body: .data(data),
                    bucket: bucket,
                    checksumSHA256: Data(digest).base64EncodedString(),
                    contentLength: data.count,
                    key: key,
                    metadata: Self.objectMetadata(sha256: uploadedSHA256),
                    storageClass: storageClass
                )
            )
        }
        if let onProgress {
            await onProgress(Int64(data.count))
        }
    }

    private func uploadMultipartFile(
        fileURL: URL,
        fileSize: Int64,
        bucket: String,
        key: String,
        storageClass: S3ClientTypes.StorageClass,
        fileRecordID: Int64?,
        fileSHA256: String?,
        resumeToken: String,
        modifiedAt: Date,
        multipartPartConcurrency: Int,
        onProgress: ((Int64) async -> Void)?
    ) async throws {
        struct UploadedPart: Sendable {
            let partNumber: Int
            let eTag: String
            let byteCount: Int64
        }

        let partSize = Self.partSize(for: fileSize)
        let totalParts = max(1, Int((fileSize + Int64(partSize) - 1) / Int64(partSize)))
        var uploadState = try await resumeOrCreateMultipartUpload(
            bucket: bucket,
            key: key,
            storageClass: storageClass,
            fileRecordID: fileRecordID,
            fileSHA256: fileSHA256,
            resumeToken: resumeToken,
            totalParts: totalParts
        )

        var uploadedBytes = Self.totalUploadedBytes(
            for: Array(uploadState.completedPartsByNumber.keys),
            totalParts: totalParts,
            fileSize: fileSize,
            partSize: partSize
        )

        if let onProgress {
            await onProgress(uploadedBytes)
        }

        let pendingPartNumbers = (1...totalParts).filter { uploadState.completedPartsByNumber[$0] == nil }
        if !pendingPartNumbers.isEmpty {
            let cappedByMemory = effectiveMultipartPartConcurrency(
                requestedConcurrency: multipartPartConcurrency,
                partSize: partSize
            )
            let partConcurrency = max(1, min(cappedByMemory, pendingPartNumbers.count))
            let uploadID = uploadState.uploadID

            try await BoundedTaskRunner.run(
                inputs: pendingPartNumbers,
                maxConcurrentTasks: partConcurrency,
                operation: { [self] partNumber in
                    let expectedPartBytes = Self.expectedPartSize(
                        partNumber: partNumber,
                        totalParts: totalParts,
                        fileSize: fileSize,
                        partSize: partSize
                    )

                    return try await self.withMultipartMemoryReservation(bytes: expectedPartBytes) {
                        let partData = try Self.readPartData(
                            fileURL: fileURL,
                            partNumber: partNumber,
                            totalParts: totalParts,
                            fileSize: fileSize,
                            partSize: partSize
                        )

                        let partOutput = try await self.performS3Operation("uploadPart #\(partNumber)") {
                            try await self.s3Client.uploadPart(
                                input: UploadPartInput(
                                    body: .data(partData),
                                    bucket: bucket,
                                    contentLength: partData.count,
                                    key: key,
                                    partNumber: partNumber,
                                    uploadId: uploadID
                                )
                            )
                        }

                        guard let eTag = partOutput.eTag else {
                            throw GlacierClientError.missingMultipartETag(partNumber: partNumber)
                        }

                        return UploadedPart(
                            partNumber: partNumber,
                            eTag: eTag,
                            byteCount: Int64(partData.count)
                        )
                    }
                },
                onSuccess: { [self] uploadedPart in
                    uploadState.completedPartsByNumber[uploadedPart.partNumber] = S3ClientTypes.CompletedPart(
                        eTag: uploadedPart.eTag,
                        partNumber: uploadedPart.partNumber
                    )
                    uploadedBytes += uploadedPart.byteCount
                    if let onProgress {
                        await onProgress(uploadedBytes)
                    }
                    try self.updateMultipartProgressInDatabase(uploadState: &uploadState)
                }
            )
        }

        if uploadedBytes != fileSize {
            throw GlacierClientError.incompleteFileRead(
                expectedBytes: fileSize,
                actualBytes: uploadedBytes
            )
        }

        // Each part is checksummed in transit (the SDK sends a CRC32 that S3 verifies). The SHA-256 in
        // the metadata was set when the upload started, so refuse to finish if the file changed since.
        let currentAttributes = try? fileManager.attributesOfItem(atPath: fileURL.path)
        let currentSize = (currentAttributes?[.size] as? NSNumber)?.int64Value
        let currentModifiedAt = currentAttributes?[.modificationDate] as? Date
        if currentSize != fileSize || currentModifiedAt != modifiedAt {
            let changedUploadID = uploadState.uploadID
            _ = try? await performS3Operation("abortMultipartUpload") {
                try await s3Client.abortMultipartUpload(
                    input: AbortMultipartUploadInput(bucket: bucket, key: key, uploadId: changedUploadID)
                )
            }
            if let recordID = uploadState.record?.id {
                _ = try? database?.deleteMultipartUpload(id: recordID)
            }
            markFileChanged(
                fileRecordID: fileRecordID,
                fileSize: currentSize ?? fileSize,
                modifiedAt: currentModifiedAt ?? modifiedAt
            )
            throw GlacierClientError.fileChangedDuringUpload(fileURL.path)
        }

        let completedParts = uploadState.completedPartsByNumber
            .keys
            .sorted()
            .compactMap { uploadState.completedPartsByNumber[$0] }

        _ = try await performS3Operation("completeMultipartUpload") {
            try await s3Client.completeMultipartUpload(
                input: CompleteMultipartUploadInput(
                    bucket: bucket,
                    key: key,
                    multipartUpload: S3ClientTypes.CompletedMultipartUpload(parts: completedParts),
                    uploadId: uploadState.uploadID
                )
            )
        }

        if let recordID = uploadState.record?.id {
            _ = try? database?.deleteMultipartUpload(id: recordID)
        }
    }

    func abortStaleMultipartUploads(olderThan: TimeInterval) async {
        guard olderThan > 0, let database else {
            return
        }

        let cutoffDate = Date().addingTimeInterval(-olderThan)
        let staleUploads: [MultipartUploadRecord]
        do {
            staleUploads = try database.pendingMultipartUploads()
                .filter { $0.lastUpdatedAt <= cutoffDate }
        } catch {
            print("Failed to query stale multipart uploads: \(error.localizedDescription)")
            return
        }

        for upload in staleUploads {
            guard let recordID = upload.id else {
                continue
            }

            do {
                _ = try await performS3Operation("abortMultipartUpload") {
                    try await s3Client.abortMultipartUpload(
                        input: AbortMultipartUploadInput(
                            bucket: upload.bucket,
                            key: upload.key,
                            uploadId: upload.uploadId
                        )
                    )
                }
                _ = try? database.deleteMultipartUpload(id: recordID)
            } catch {
                let underlyingError = Self.unwrapOperationError(error)
                if Self.httpStatusCode(for: underlyingError) == 404 {
                    _ = try? database.deleteMultipartUpload(id: recordID)
                } else {
                    print(
                        "Failed to abort stale multipart upload \(upload.uploadId): \(underlyingError.localizedDescription)"
                    )
                }
            }
        }
    }

    private func resumeOrCreateMultipartUpload(
        bucket: String,
        key: String,
        storageClass: S3ClientTypes.StorageClass,
        fileRecordID: Int64?,
        fileSHA256: String?,
        resumeToken: String,
        totalParts: Int
    ) async throws -> MultipartUploadState {
        if let existingRecord = try existingMultipartUploadRecord(bucket: bucket, key: key) {
            if existingRecord.resumeToken == resumeToken {
                do {
                    let verifiedCompletedParts = try await verifiedCompletedParts(
                        bucket: bucket,
                        key: key,
                        uploadID: existingRecord.uploadId,
                        totalParts: totalParts
                    )

                    var state = MultipartUploadState(
                        uploadID: existingRecord.uploadId,
                        record: existingRecord,
                        completedPartsByNumber: verifiedCompletedParts
                    )
                    try updateMultipartProgressInDatabase(uploadState: &state)
                    return state
                } catch {
                    let underlyingError = Self.unwrapOperationError(error)
                    if Self.httpStatusCode(for: underlyingError) == 404, let recordID = existingRecord.id {
                        _ = try? database?.deleteMultipartUpload(id: recordID)
                    } else {
                        throw error
                    }
                }
            } else {
                await invalidateMultipartUploadRecord(existingRecord)
            }
        }

        let createOutput = try await performS3Operation("createMultipartUpload") {
            try await s3Client.createMultipartUpload(
                input: CreateMultipartUploadInput(
                    bucket: bucket,
                    key: key,
                    metadata: Self.objectMetadata(sha256: fileSHA256),
                    storageClass: storageClass
                )
            )
        }
        guard let uploadID = createOutput.uploadId, !uploadID.isEmpty else {
            throw GlacierClientError.missingMultipartUploadID
        }

        var uploadRecord: MultipartUploadRecord?
        if let database, let fileRecordID {
            var newRecord = MultipartUploadRecord(
                fileRecordId: fileRecordID,
                bucket: bucket,
                key: key,
                uploadId: uploadID,
                resumeToken: resumeToken,
                totalParts: totalParts,
                completedPartsJSON: "[]",
                createdAt: Date(),
                lastUpdatedAt: Date()
            )
            try database.insertMultipartUpload(&newRecord)
            uploadRecord = newRecord
        }

        return MultipartUploadState(
            uploadID: uploadID,
            record: uploadRecord,
            completedPartsByNumber: [:]
        )
    }

    private func existingMultipartUploadRecord(bucket: String, key: String) throws -> MultipartUploadRecord? {
        guard let database else {
            return nil
        }

        return try database.pendingMultipartUpload(bucket: bucket, key: key)
    }

    private func invalidateMultipartUploadRecord(_ record: MultipartUploadRecord) async {
        do {
            _ = try await performS3Operation("abortMultipartUpload") {
                try await s3Client.abortMultipartUpload(
                    input: AbortMultipartUploadInput(
                        bucket: record.bucket,
                        key: record.key,
                        uploadId: record.uploadId
                    )
                )
            }
        } catch {
            let underlyingError = Self.unwrapOperationError(error)
            if Self.httpStatusCode(for: underlyingError) != 404 {
                print(
                    "Failed to abort mismatched multipart upload \(record.uploadId): \(underlyingError.localizedDescription)"
                )
            }
        }

        if let recordID = record.id {
            _ = try? database?.deleteMultipartUpload(id: recordID)
        }
    }

    private func storedFileRecord(id fileRecordID: Int64?) -> FileRecord? {
        guard let fileRecordID, let database else {
            return nil
        }
        return try? database.fetchFile(id: fileRecordID)
    }

    /// Updates the stored size, modification time and hash to match what was actually uploaded.
    private func refreshFileRecord(fileRecordID: Int64, fileSize: Int64, modifiedAt: Date, sha256: String) {
        try? database?.updateFileContentState(
            id: fileRecordID,
            fileSize: fileSize,
            modifiedAt: modifiedAt,
            sha256: sha256
        )
    }

    /// Clears the stored hash of a file that changed mid-backup, so the retry hashes the new contents.
    private func markFileChanged(fileRecordID: Int64?, fileSize: Int64, modifiedAt: Date) {
        guard let fileRecordID else {
            return
        }
        refreshFileRecord(fileRecordID: fileRecordID, fileSize: fileSize, modifiedAt: modifiedAt, sha256: "")
    }

    private func verifiedCompletedParts(
        bucket: String,
        key: String,
        uploadID: String,
        totalParts: Int
    ) async throws -> [Int: S3ClientTypes.CompletedPart] {
        let listedParts = try await listUploadedParts(bucket: bucket, key: key, uploadID: uploadID)
        var completedPartsByNumber: [Int: S3ClientTypes.CompletedPart] = [:]

        for part in listedParts {
            guard
                let partNumber = part.partNumber,
                partNumber > 0,
                partNumber <= totalParts,
                let eTag = part.eTag
            else {
                continue
            }
            completedPartsByNumber[partNumber] = S3ClientTypes.CompletedPart(
                eTag: eTag,
                partNumber: partNumber
            )
        }

        return completedPartsByNumber
    }

    private func listUploadedParts(
        bucket: String,
        key: String,
        uploadID: String
    ) async throws -> [S3ClientTypes.Part] {
        var partNumberMarker: String?
        var uploadedParts: [S3ClientTypes.Part] = []

        while true {
            let output = try await performS3Operation("listParts") {
                try await s3Client.listParts(
                    input: ListPartsInput(
                        bucket: bucket,
                        key: key,
                        partNumberMarker: partNumberMarker,
                        uploadId: uploadID
                    )
                )
            }

            uploadedParts.append(contentsOf: output.parts ?? [])

            guard output.isTruncated == true, let nextMarker = output.nextPartNumberMarker, !nextMarker.isEmpty else {
                break
            }
            partNumberMarker = nextMarker
        }

        return uploadedParts
    }

    private func updateMultipartProgressInDatabase(uploadState: inout MultipartUploadState) throws {
        guard let database, var record = uploadState.record, let recordID = record.id else {
            return
        }

        let completedPartsJSON = try Self.completedPartsJSON(from: uploadState.completedPartsByNumber)
        try database.updateCompletedParts(
            id: recordID,
            completedPartsJSON: completedPartsJSON,
            lastUpdatedAt: Date()
        )
        record.completedPartsJSON = completedPartsJSON
        record.lastUpdatedAt = Date()
        uploadState.record = record
    }

    private func performS3Operation<T>(
        _ operation: String,
        _ action: () async throws -> T
    ) async throws -> T {
        var retryIndex = 0

        while true {
            do {
                return try await action()
            } catch is CancellationError {
                throw CancellationError()
            } catch {
                guard Self.shouldRetryOperation(for: error), retryIndex < Self.maxS3Retries else {
                    throw GlacierClientError.s3OperationFailed(operation: operation, underlying: error)
                }

                let delaySeconds = Self.retryBackoffSeconds[retryIndex]
                print(
                    "Retrying S3 \(operation) in \(delaySeconds)s (attempt \(retryIndex + 1)/\(Self.maxS3Retries))"
                )
                try await Task.sleep(nanoseconds: delaySeconds * 1_000_000_000)
                retryIndex += 1
            }
        }
    }

    private static func shouldRetryOperation(for error: Error) -> Bool {
        if let statusCode = httpStatusCode(for: error) {
            if statusCode == 403 || statusCode == 404 {
                return false
            }
            return statusCode == 500 || statusCode == 503
        }

        return isNetworkError(error)
    }

    private static func httpStatusCode(for error: Error) -> Int? {
        let candidateError = unwrapOperationError(error)
        return (candidateError as? any HTTPError)?.httpResponse.statusCode.rawValue
    }

    private static func isNetworkError(_ error: Error) -> Bool {
        let candidateError = unwrapOperationError(error)
        if candidateError is URLError {
            return true
        }

        let nsError = candidateError as NSError
        return nsError.domain == NSURLErrorDomain
    }

    private static func unwrapOperationError(_ error: Error) -> Error {
        guard case .s3OperationFailed(_, let underlying) = error as? GlacierClientError else {
            return error
        }
        return underlying
    }

    private static func resolveStorageClass(_ value: String) throws -> S3ClientTypes.StorageClass {
        guard let storageClass = S3ClientTypes.StorageClass(rawValue: value) else {
            throw GlacierClientError.unsupportedStorageClass(value)
        }

        if case .sdkUnknown = storageClass {
            throw GlacierClientError.unsupportedStorageClass(value)
        }

        return storageClass
    }

    private static func partSize(for fileSize: Int64) -> Int {
        let maxParts = 10_000.0
        let minRequiredForPartLimit = Int(ceil(Double(fileSize) / maxParts))
        return max(
            minimumPartSizeBytes,
            max(defaultPartSizeBytes, minRequiredForPartLimit)
        )
    }

    private static func expectedPartSize(
        partNumber: Int,
        totalParts: Int,
        fileSize: Int64,
        partSize: Int
    ) -> Int64 {
        if partNumber < totalParts {
            return Int64(partSize)
        }

        let priorPartsBytes = Int64(max(totalParts - 1, 0)) * Int64(partSize)
        return max(fileSize - priorPartsBytes, 0)
    }

    private func effectiveMultipartPartConcurrency(
        requestedConcurrency: Int,
        partSize: Int
    ) -> Int {
        let normalizedRequested = max(1, requestedConcurrency)
        let normalizedPartSize = max(Int64(partSize), 1)
        let maxByMemoryBudget = max(1, Int(multipartBufferedBytesBudget / normalizedPartSize))
        return max(1, min(normalizedRequested, maxByMemoryBudget))
    }

    private static func resolvedBufferedMultipartBytes(
        processInfo: ProcessInfo = .processInfo
    ) -> Int64 {
        let minimumBudget = max(minimumBufferedMultipartBytes, 1)
        let maximumBudget = max(maximumBufferedMultipartBytes, minimumBudget)

        if let overriddenBudget = overriddenBufferedMultipartBytes(environment: processInfo.environment) {
            return min(max(overriddenBudget, minimumBudget), maximumBudget)
        }

        let derivedBudget = processInfo.physicalMemory / bufferedMultipartBudgetDivisor
        let normalizedMinimum = UInt64(minimumBudget)
        let normalizedMaximum = UInt64(maximumBudget)
        let clampedBudget = min(max(derivedBudget, normalizedMinimum), normalizedMaximum)
        return Int64(clampedBudget)
    }

    private static func normalizedMultipartBufferedBytesBudget(_ value: Int64) -> Int64 {
        let minimumBudget = max(minimumBufferedMultipartBytes, 1)
        let maximumBudget = max(maximumBufferedMultipartBytes, minimumBudget)
        return min(max(value, minimumBudget), maximumBudget)
    }

    private static func overriddenBufferedMultipartBytes(
        environment: [String: String]
    ) -> Int64? {
        guard
            let rawValue = environment[bufferedMultipartBudgetOverrideEnvironmentKey]?
                .trimmingCharacters(in: .whitespacesAndNewlines),
            let parsedMegabytes = Int64(rawValue),
            parsedMegabytes > 0
        else {
            return nil
        }

        let megabyte: Int64 = 1024 * 1024
        let minimumMegabytes = max(minimumBufferedMultipartBytes / megabyte, 1)
        let maximumMegabytes = max(maximumBufferedMultipartBytes / megabyte, minimumMegabytes)
        let clampedMegabytes = min(max(parsedMegabytes, minimumMegabytes), maximumMegabytes)
        return clampedMegabytes * megabyte
    }

    private func withMultipartMemoryReservation<T>(
        bytes: Int64,
        operation: () async throws -> T
    ) async throws -> T {
        let reservationBytes = min(max(bytes, 1), multipartBufferedBytesBudget)
        try await multipartMemoryLimiter.reserve(bytes: reservationBytes)
        do {
            let result = try await operation()
            await multipartMemoryLimiter.release(bytes: reservationBytes)
            return result
        } catch {
            await multipartMemoryLimiter.release(bytes: reservationBytes)
            throw error
        }
    }

    private static func totalUploadedBytes(
        for partNumbers: [Int],
        totalParts: Int,
        fileSize: Int64,
        partSize: Int
    ) -> Int64 {
        partNumbers.reduce(Int64(0)) { partialResult, partNumber in
            partialResult + expectedPartSize(
                partNumber: partNumber,
                totalParts: totalParts,
                fileSize: fileSize,
                partSize: partSize
            )
        }
    }

    private static func completedPartsJSON(from partsByNumber: [Int: S3ClientTypes.CompletedPart]) throws -> String {
        let orderedParts = partsByNumber.keys.sorted().compactMap { partNumber -> PersistedCompletedPart? in
            guard let eTag = partsByNumber[partNumber]?.eTag else {
                return nil
            }
            return PersistedCompletedPart(partNumber: partNumber, eTag: eTag)
        }

        let encodedParts = try JSONEncoder().encode(orderedParts)
        return String(decoding: encodedParts, as: UTF8.self)
    }

    private static func objectMetadata(sha256: String?) -> [String: String]? {
        let normalizedHash = normalizedSHA256(sha256)
        guard !normalizedHash.isEmpty else {
            return nil
        }
        return [sha256MetadataKey: normalizedHash]
    }

    private static func sha256FromMetadata(_ metadata: [String: String]?) -> String? {
        guard let metadata else {
            return nil
        }

        for (key, value) in metadata {
            if key.lowercased() == sha256MetadataKey {
                let normalizedHash = normalizedSHA256(value)
                return normalizedHash.isEmpty ? nil : normalizedHash
            }
        }

        return nil
    }

    private static func normalizedSHA256(_ value: String?) -> String {
        value?
            .trimmingCharacters(in: .whitespacesAndNewlines)
            .lowercased() ?? ""
    }

    private static func multipartResumeToken(
        fileSize: Int64,
        modifiedAt: Date,
        sha256: String?
    ) -> String {
        let modifiedAtNanoseconds = Int64((modifiedAt.timeIntervalSince1970 * 1_000_000_000).rounded(.towardZero))
        let normalizedHash = sha256?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        return "\(fileSize):\(modifiedAtNanoseconds):\(normalizedHash)"
    }

    private static func normalizedObjectKey(_ key: String) -> String {
        key
            .trimmingCharacters(in: .whitespacesAndNewlines)
            .replacingOccurrences(of: "\\", with: "/")
            .trimmingCharacters(in: CharacterSet(charactersIn: "/"))
    }

    private static func seek(fileHandle: FileHandle, toOffset offset: UInt64) throws {
        if #available(macOS 11, *) {
            try fileHandle.seek(toOffset: offset)
        } else {
            fileHandle.seek(toFileOffset: offset)
        }
    }

    private static func read(fileHandle: FileHandle, upToCount count: Int) throws -> Data? {
        if #available(macOS 11, *) {
            return try fileHandle.read(upToCount: count)
        }
        return fileHandle.readData(ofLength: count)
    }

    private static func readPartData(
        fileURL: URL,
        partNumber: Int,
        totalParts: Int,
        fileSize: Int64,
        partSize: Int
    ) throws -> Data {
        let partOffset = Int64(partNumber - 1) * Int64(partSize)
        let bytesToRead = Int(expectedPartSize(
            partNumber: partNumber,
            totalParts: totalParts,
            fileSize: fileSize,
            partSize: partSize
        ))

        let fileHandle: FileHandle
        do {
            fileHandle = try FileHandle(forReadingFrom: fileURL)
        } catch {
            throw GlacierClientError.unreadableFile(fileURL.path)
        }

        defer {
            close(fileHandle: fileHandle)
        }

        try seek(fileHandle: fileHandle, toOffset: UInt64(partOffset))
        guard let partData = try read(fileHandle: fileHandle, upToCount: bytesToRead), !partData.isEmpty else {
            throw GlacierClientError.incompleteFileRead(
                expectedBytes: fileSize,
                actualBytes: max(partOffset, 0)
            )
        }

        return partData
    }

    private static func close(fileHandle: FileHandle) {
        if #available(macOS 11, *) {
            try? fileHandle.close()
        } else {
            fileHandle.closeFile()
        }
    }

    private struct PersistedCompletedPart: Codable {
        let partNumber: Int
        let eTag: String
    }

    private struct MultipartUploadState {
        let uploadID: String
        var record: MultipartUploadRecord?
        var completedPartsByNumber: [Int: S3ClientTypes.CompletedPart]
    }

    private struct SSOCacheToken: Sendable {
        let startURL: String
        let accessToken: String
        let expiresAt: Date
    }

    private struct ExportCredentialsProcessOutput: Decodable {
        let accessKeyID: String
        let secretAccessKey: String
        let sessionToken: String?
        let expiration: String?

        enum CodingKeys: String, CodingKey {
            case accessKeyID = "AccessKeyId"
            case secretAccessKey = "SecretAccessKey"
            case sessionToken = "SessionToken"
            case expiration = "Expiration"
        }
    }

    private static func resolveRegion(
        preferredRegion: String?,
        authMethod: AppState.Settings.AuthenticationMethod,
        ssoProfileName: String?,
        environment: [String: String],
        fileManager: FileManager
    ) -> String? {
        let normalizedPreferredRegion = trimmed(preferredRegion)
        if !normalizedPreferredRegion.isEmpty {
            return normalizedPreferredRegion
        }

        if authMethod == .ssoProfile,
           let normalizedProfileName = normalizedProfileName(ssoProfileName),
           let profile = ssoProfile(named: normalizedProfileName, fileManager: fileManager)
        {
            if let profileRegion = profile.region, !trimmed(profileRegion).isEmpty {
                return profileRegion
            }

            if !trimmed(profile.ssoRegion).isEmpty {
                return profile.ssoRegion
            }
        }

        if let configRegion = regionFromAWSConfig(fileManager: fileManager) {
            return configRegion
        }

        let environmentRegion = trimmed(environment["AWS_REGION"])
        if !environmentRegion.isEmpty {
            return environmentRegion
        }

        let fallbackEnvironmentRegion = trimmed(environment["AWS_DEFAULT_REGION"])
        if !fallbackEnvironmentRegion.isEmpty {
            return fallbackEnvironmentRegion
        }

        return nil
    }

    private static func credentialsFromSSOProfile(
        profileName: String,
        environment: [String: String],
        fileManager: FileManager
    ) -> AWSCredentials? {
        guard case .valid = ssoTokenStatus(profileName: profileName, fileManager: fileManager) else {
            return nil
        }

        return credentialsFromAWSCLIProcess(profileName: profileName, environment: environment)
    }

    private static func credentialsFromAWSCLIProcess(
        profileName: String,
        environment: [String: String]
    ) -> AWSCredentials? {
        let process = Process()
        let processEnvironment = AWSCLI.makeEnvironment(
            base: environment,
            profileName: profileName
        )
        guard let awsExecutableURL = AWSCLI.executableURL(environment: processEnvironment) else {
            return nil
        }

        process.executableURL = awsExecutableURL
        process.arguments = [
            "configure",
            "export-credentials",
            "--profile",
            profileName,
            "--format",
            "process"
        ]
        process.environment = processEnvironment

        let outputPipe = Pipe()
        process.standardOutput = outputPipe
        process.standardError = Pipe()

        do {
            try process.run()
        } catch {
            return nil
        }

        process.waitUntilExit()
        guard process.terminationStatus == 0 else {
            return nil
        }

        let outputData = outputPipe.fileHandleForReading.readDataToEndOfFile()
        guard
            !outputData.isEmpty,
            let exportedCredentials = try? JSONDecoder().decode(ExportCredentialsProcessOutput.self, from: outputData)
        else {
            return nil
        }

        let accessKey = trimmed(exportedCredentials.accessKeyID)
        let secretKey = trimmed(exportedCredentials.secretAccessKey)
        guard !accessKey.isEmpty, !secretKey.isEmpty else {
            return nil
        }

        let sessionToken = trimmed(exportedCredentials.sessionToken)
        let expiration = parseDate(exportedCredentials.expiration)
        return AWSCredentials(
            accessKey: accessKey,
            secretKey: secretKey,
            sessionToken: sessionToken.isEmpty ? nil : sessionToken,
            expiration: expiration
        )
    }

    private static func validTokenCacheEntry(
        matchingStartURL startURL: String,
        fileManager: FileManager
    ) -> SSOCacheToken? {
        let cacheDirectoryURL = awsDirectoryURL(fileManager: fileManager)
            .appendingPathComponent("sso", isDirectory: true)
            .appendingPathComponent("cache", isDirectory: true)

        guard let cacheFiles = try? fileManager.contentsOfDirectory(
            at: cacheDirectoryURL,
            includingPropertiesForKeys: nil,
            options: [.skipsHiddenFiles]
        ) else {
            return nil
        }

        let normalizedStartURL = trimmed(startURL)
        guard !normalizedStartURL.isEmpty else {
            return nil
        }

        let matchingTokens = cacheFiles
            .filter { $0.pathExtension.caseInsensitiveCompare("json") == .orderedSame }
            .compactMap(parseSSOCacheToken(from:))
            .filter { $0.startURL.caseInsensitiveCompare(normalizedStartURL) == .orderedSame }

        return matchingTokens.max(by: { $0.expiresAt < $1.expiresAt })
    }

    private static func parseSSOCacheToken(from fileURL: URL) -> SSOCacheToken? {
        guard
            let data = try? Data(contentsOf: fileURL),
            let jsonObject = try? JSONSerialization.jsonObject(with: data),
            let json = jsonObject as? [String: Any]
        else {
            return nil
        }

        let startURL = trimmed((json["startUrl"] as? String) ?? (json["start_url"] as? String))
        let accessToken = trimmed((json["accessToken"] as? String) ?? (json["access_token"] as? String))
        let expiresAtRaw = trimmed((json["expiresAt"] as? String) ?? (json["expires_at"] as? String))
        guard
            !startURL.isEmpty,
            !accessToken.isEmpty,
            !expiresAtRaw.isEmpty,
            let expiresAt = parseDate(expiresAtRaw)
        else {
            return nil
        }

        return SSOCacheToken(
            startURL: startURL,
            accessToken: accessToken,
            expiresAt: expiresAt
        )
    }

    private static func parseDate(_ value: String?) -> Date? {
        let normalizedValue = trimmed(value)
        guard !normalizedValue.isEmpty else {
            return nil
        }

        let iso8601WithFractionalSeconds = ISO8601DateFormatter()
        iso8601WithFractionalSeconds.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        if let date = iso8601WithFractionalSeconds.date(from: normalizedValue) {
            return date
        }

        let iso8601 = ISO8601DateFormatter()
        iso8601.formatOptions = [.withInternetDateTime]
        if let date = iso8601.date(from: normalizedValue) {
            return date
        }

        let awsUTCDateFormatter = DateFormatter()
        awsUTCDateFormatter.locale = Locale(identifier: "en_US_POSIX")
        awsUTCDateFormatter.timeZone = TimeZone(secondsFromGMT: 0)
        awsUTCDateFormatter.dateFormat = "yyyy-MM-dd'T'HH:mm:ss'UTC'"
        if let date = awsUTCDateFormatter.date(from: normalizedValue) {
            return date
        }

        let awsOffsetDateFormatter = DateFormatter()
        awsOffsetDateFormatter.locale = Locale(identifier: "en_US_POSIX")
        awsOffsetDateFormatter.timeZone = TimeZone(secondsFromGMT: 0)
        awsOffsetDateFormatter.dateFormat = "yyyy-MM-dd'T'HH:mm:ssZ"
        return awsOffsetDateFormatter.date(from: normalizedValue)
    }

    private static func normalized(credentials: AWSCredentials?) -> AWSCredentials? {
        guard let credentials else {
            return nil
        }

        let accessKey = trimmed(credentials.accessKey)
        let secretKey = trimmed(credentials.secretKey)
        guard !accessKey.isEmpty, !secretKey.isEmpty else {
            return nil
        }

        let sessionToken = trimmed(credentials.sessionToken)
        return AWSCredentials(
            accessKey: accessKey,
            secretKey: secretKey,
            sessionToken: sessionToken.isEmpty ? nil : sessionToken,
            expiration: credentials.expiration
        )
    }

    private static func credentialsFromEnvironment(_ environment: [String: String]) -> AWSCredentials? {
        let accessKey = trimmed(environment["AWS_ACCESS_KEY_ID"])
        let secretKey = trimmed(environment["AWS_SECRET_ACCESS_KEY"])
        guard !accessKey.isEmpty, !secretKey.isEmpty else {
            return nil
        }

        let sessionToken = trimmed(environment["AWS_SESSION_TOKEN"])
        return AWSCredentials(
            accessKey: accessKey,
            secretKey: secretKey,
            sessionToken: sessionToken.isEmpty ? nil : sessionToken
        )
    }

    private static func parseDefaultProfile(from fileURL: URL, fileManager: FileManager) -> [String: String]? {
        let sections = parseINI(from: fileURL, fileManager: fileManager)
        return profileSection(named: "default", in: sections)
    }

    private static func profileSection(
        named profileName: String,
        in sections: [String: [String: String]]
    ) -> [String: String]? {
        let normalizedProfileName = normalizedProfileName(profileName) ?? "default"
        let candidateSectionNames: [String]
        if normalizedProfileName.caseInsensitiveCompare("default") == .orderedSame {
            candidateSectionNames = ["default", "profile default"]
        } else {
            candidateSectionNames = ["profile \(normalizedProfileName)", normalizedProfileName]
        }

        for sectionName in candidateSectionNames {
            if let section = section(named: sectionName, in: sections) {
                return section
            }
        }
        return nil
    }

    private static func ssoSessionSection(
        named sessionName: String,
        in sections: [String: [String: String]]
    ) -> [String: String]? {
        let normalizedSessionName = trimmed(sessionName)
        guard !normalizedSessionName.isEmpty else {
            return nil
        }

        let candidateSectionNames = [
            "sso-session \(normalizedSessionName)",
            "sso_session \(normalizedSessionName)",
            normalizedSessionName
        ]

        for sectionName in candidateSectionNames {
            if let section = section(named: sectionName, in: sections) {
                return section
            }
        }
        return nil
    }

    private static func section(named expectedName: String, in sections: [String: [String: String]]) -> [String: String]? {
        sections.first(where: { $0.key.caseInsensitiveCompare(expectedName) == .orderedSame })?.value
    }

    private static func parseINI(from fileURL: URL, fileManager: FileManager) -> [String: [String: String]] {
        guard
            fileManager.fileExists(atPath: fileURL.path),
            let data = try? Data(contentsOf: fileURL),
            var contents = String(data: data, encoding: .utf8)
        else {
            return [:]
        }

        contents = contents
            .replacingOccurrences(of: "\r\n", with: "\n")
            .replacingOccurrences(of: "\r", with: "\n")

        var sections: [String: [String: String]] = [:]
        var currentSection = ""

        for rawLine in contents.components(separatedBy: .newlines) {
            var line = rawLine.trimmingCharacters(in: .whitespacesAndNewlines)
            if line.isEmpty {
                continue
            }

            if let firstCharacter = line.first, firstCharacter == "#" || firstCharacter == ";" {
                continue
            }

            if let commentStart = line.firstIndex(where: { $0 == "#" || $0 == ";" }) {
                line = String(line[..<commentStart]).trimmingCharacters(in: .whitespacesAndNewlines)
                if line.isEmpty {
                    continue
                }
            }

            if line.hasPrefix("[") && line.hasSuffix("]") {
                currentSection = String(line.dropFirst().dropLast()).trimmingCharacters(in: .whitespacesAndNewlines)
                continue
            }

            guard !currentSection.isEmpty else {
                continue
            }

            let keyValue = line.split(separator: "=", maxSplits: 1, omittingEmptySubsequences: false)
            guard keyValue.count == 2 else {
                continue
            }

            let key = String(keyValue[0])
                .trimmingCharacters(in: .whitespacesAndNewlines)
                .lowercased()
            let value = String(keyValue[1])
                .trimmingCharacters(in: .whitespacesAndNewlines)

            guard !key.isEmpty else {
                continue
            }

            sections[currentSection, default: [:]][key] = value
        }

        return sections
    }

    private static func awsDirectoryURL(fileManager: FileManager) -> URL {
        fileManager.homeDirectoryForCurrentUser
            .appendingPathComponent(".aws", isDirectory: true)
    }

    private static func normalizedProfileName(_ value: String?) -> String? {
        let normalizedValue = trimmed(value)
        return normalizedValue.isEmpty ? nil : normalizedValue
    }

    private static func trimmed(_ value: String?) -> String {
        (value ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
    }
}
