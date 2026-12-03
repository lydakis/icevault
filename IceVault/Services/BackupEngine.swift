import Foundation
import protocol AWSClientRuntime.AWSServiceError
import protocol ClientRuntime.HTTPError

enum BackupEngineError: LocalizedError {
    case invalidSettings(String)
    case databaseUnavailable(String)
    case missingFileRecordID(String)
    case uploadsDeferred(pendingCount: Int, firstErrorDescription: String?)
    case sourceUnreadable(path: String, reason: String)
    case bucketVersioningNotEnabled(bucket: String, state: BucketVersioningState)
    case anotherBackupRunning
    case missingSourceKeyPrefix(String)
    case bucketFolderTaken(prefix: String, bucket: String)

    var errorDescription: String? {
        switch self {
        case .invalidSettings(let message):
            return message
        case .databaseUnavailable(let message):
            return "Backup database unavailable: \(message)"
        case .missingFileRecordID(let relativePath):
            return "Missing database identifier for pending file: \(relativePath)"
        case .uploadsDeferred(let pendingCount, let firstErrorDescription):
            let normalizedPendingCount = max(pendingCount, 0)
            guard let firstErrorDescription, !firstErrorDescription.isEmpty else {
                return "Backup finished scanning, but \(normalizedPendingCount) file(s) remain pending after upload failures."
            }
            return "Backup finished scanning, but \(normalizedPendingCount) file(s) remain pending after upload failures. First error: \(firstErrorDescription)"
        case .anotherBackupRunning:
            return "Another IceVault backup is already running, so this one was skipped."
        case .bucketFolderTaken(let prefix, let bucket):
            return "Bucket \(bucket) already has files under \(prefix)/, probably from another Mac's backup, so backing up there would overwrite them. Choose another bucket, or rename this Mac in System Settings > General > Sharing and back up a new source folder."
        case .missingSourceKeyPrefix(let sourceRoot):
            return "IceVault has no bucket folder recorded for \(sourceRoot). Run the backup again."
        case .sourceUnreadable(let path, let reason):
            return "IceVault can't read the source folder \(path) (\(reason)). Give IceVault Full Disk Access in System Settings > Privacy & Security, then run the backup again."
        case .bucketVersioningNotEnabled(let bucket, let state):
            let stateDescription = state == .suspended ? "suspended" : "not enabled"
            return "Versioning is \(stateDescription) on bucket \(bucket), so a changed or corrupted file would overwrite the only backup copy. Turn on versioning in the S3 console (bucket > Properties > Bucket Versioning), or allow unversioned buckets in IceVault Settings."
        }
    }
}

/// Thread-safety invariant: stored properties are immutable after initialization, and
/// per-run mutable state is kept in local actors/value types inside `run`.
final class BackupEngine: @unchecked Sendable {
    typealias GlacierClientFactory = (
        _ accessKey: String,
        _ secretKey: String,
        _ sessionToken: String?,
        _ region: String,
        _ database: DatabaseService?
    ) throws -> GlacierClient

    private static let staleMultipartUploadThreshold: TimeInterval = 24 * 60 * 60

    /// Test hook: runs once every upload has been handed to the upload loop (scan and audit done).
    var afterAllUploadsScheduled: (@Sendable () async -> Void)?
    private static let remoteValidationConcurrency = 4
    private static let scanSyncBatchSize = 128
    private static let discoveryProgressUpdateBatchSize = 128
    private static let remoteAuditBatchSize = 256
    /// Each uploaded file's S3 copy is re-checked at most this often. Checking every file on every
    /// daily run costs one HEAD request per file per day, which for large backups exceeds storage costs.
    static let remoteAuditInterval: TimeInterval = 30 * 24 * 60 * 60
    private static let maximumAggregateMultipartWorkers = 64
    private static let pendingPlanBufferOverrideEnvironmentKey = "ICEVAULT_MAX_BUFFERED_PENDING_PLANS"

    private enum DatabaseState {
        case available(DatabaseService)
        case unavailable(String)
    }

    private struct PendingUploadPlan: Sendable {
        let recordID: Int64
        let relativePath: String
        let localPath: String
        let objectKey: String
        let fileSize: Int64
        let sha256: String
    }

    private struct UploadProgressSnapshot: Sendable {
        let filesTotal: Int
        let bytesTotal: Int64
        let filesUploaded: Int
        let bytesUploaded: Int64
    }

    private struct RemoteValidationOutcome: Sendable {
        let recordID: Int64
        let result: RemoteObjectValidationResult
    }

    private struct PendingPlanStreamChannel {
        let stream: AsyncThrowingStream<[PendingUploadPlan], Error>
        let continuation: AsyncThrowingStream<[PendingUploadPlan], Error>.Continuation
    }

    /// Records asynchronous upload-loop failures so the scanning producer can fail fast.
    private final class UploadLoopFailureSignal: @unchecked Sendable {
        private let stateLock = NSLock()
        private var error: Error?

        func record(_ error: Error) {
            stateLock.lock()
            if self.error == nil {
                self.error = error
            }
            stateLock.unlock()
        }

        func throwIfFailed() throws {
            stateLock.lock()
            let recordedError = error
            stateLock.unlock()

            if let recordedError {
                throw recordedError
            }
        }
    }

    /// Tracks recoverable upload-loop failures so the run can complete scanning and report pending work.
    private actor DeferredUploadFailureTracker {
        private var failureCount = 0
        private var firstErrorDescription: String?

        func record(_ error: Error) {
            failureCount += 1
            if firstErrorDescription == nil {
                firstErrorDescription = error.localizedDescription
            }
        }

        func summary() -> (failureCount: Int, firstErrorDescription: String?)? {
            guard failureCount > 0 else {
                return nil
            }
            return (failureCount, firstErrorDescription)
        }
    }

    /// Captures non-deferable upload errors that can be hidden by first-failure semantics.
    private final class UploadBatchFailureSignal: @unchecked Sendable {
        private let stateLock = NSLock()
        private var firstNonDeferableError: Error?

        func record(_ error: Error, isDeferable: Bool) {
            guard !isDeferable, !(error is CancellationError) else {
                return
            }

            stateLock.lock()
            if firstNonDeferableError == nil {
                firstNonDeferableError = error
            }
            stateLock.unlock()
        }

        func nonDeferableError() -> Error? {
            stateLock.lock()
            let recordedError = firstNonDeferableError
            stateLock.unlock()
            return recordedError
        }
    }

    /// Tracks per-batch completion so failed upload attempts can release in-flight progress state.
    private actor CompletedPlanTracker {
        private var completedRecordIDs: Set<Int64> = []

        func markCompleted(recordID: Int64) {
            completedRecordIDs.insert(recordID)
        }

        func incompleteRecordIDs(from plans: [PendingUploadPlan]) -> [Int64] {
            plans
                .map(\.recordID)
                .filter { !completedRecordIDs.contains($0) }
        }
    }

    /// Bounds scan-ahead so pending upload plans cannot grow unbounded in memory.
    private actor PendingPlanBackpressureGate {
        private let maxBufferedPlans: Int
        private var availableSlots: Int
        private var isCanceled = false
        private var nextWaiterID: UInt64 = 0
        private var waiters: [UInt64: CheckedContinuation<Void, Never>] = [:]

        init(maxBufferedPlans: Int) {
            let normalizedMaxBufferedPlans = max(1, maxBufferedPlans)
            self.maxBufferedPlans = normalizedMaxBufferedPlans
            availableSlots = normalizedMaxBufferedPlans
        }

        var maxReservableSlotsPerBatch: Int {
            maxBufferedPlans
        }

        func reserve(
            slots: Int,
            whileWaiting abortCheck: (() throws -> Void)? = nil
        ) async throws {
            let normalizedSlots = max(0, slots)
            guard normalizedSlots > 0 else {
                return
            }

            while true {
                try throwIfCanceled()
                try abortCheck?()

                if availableSlots >= normalizedSlots {
                    availableSlots -= normalizedSlots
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

        func release(slots: Int) {
            guard slots > 0 else {
                return
            }

            availableSlots = min(maxBufferedPlans, availableSlots + slots)
            resumeAllWaiters()
        }

        func cancel() {
            guard !isCanceled else {
                return
            }

            isCanceled = true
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

        private func throwIfCanceled() throws {
            if isCanceled || Task.isCancelled {
                throw CancellationError()
            }
        }
    }

    private actor UploadProgressTracker {
        private struct InFlightProgress: Sendable {
            let fileSize: Int64
            var uploadedBytes: Int64
        }

        private var totalFiles: Int = 0
        private var totalBytes: Int64 = 0
        private var completedFiles: Int = 0
        private var completedBytes: Int64 = 0
        private var trackedFileSizeByRecordID: [Int64: Int64] = [:]
        // Keep only active uploads in memory so long-running backups stay bounded.
        private var inFlightByRecordID: [Int64: InFlightProgress] = [:]
        private var inFlightBytesTotal: Int64 = 0

        func register(plans: [PendingUploadPlan]) -> UploadProgressSnapshot {
            for plan in plans {
                let normalizedFileSize = max(plan.fileSize, 0)
                if trackedFileSizeByRecordID[plan.recordID] == nil {
                    trackedFileSizeByRecordID[plan.recordID] = normalizedFileSize
                    totalFiles += 1
                    totalBytes += normalizedFileSize
                }

                if let existingProgress = inFlightByRecordID[plan.recordID] {
                    inFlightBytesTotal -= existingProgress.uploadedBytes
                }

                inFlightByRecordID[plan.recordID] = InFlightProgress(
                    fileSize: normalizedFileSize,
                    uploadedBytes: 0
                )
            }
            return snapshot()
        }

        func update(recordID: Int64, uploadedBytes: Int64) -> UploadProgressSnapshot {
            guard var inFlightProgress = inFlightByRecordID[recordID] else {
                return snapshot()
            }

            let boundedProgress = min(max(uploadedBytes, 0), inFlightProgress.fileSize)
            let nextProgress = max(inFlightProgress.uploadedBytes, boundedProgress)
            inFlightBytesTotal += nextProgress - inFlightProgress.uploadedBytes
            inFlightProgress.uploadedBytes = nextProgress
            inFlightByRecordID[recordID] = inFlightProgress
            return snapshot()
        }

        func markCompleted(recordID: Int64) -> UploadProgressSnapshot {
            guard let inFlightProgress = inFlightByRecordID.removeValue(forKey: recordID) else {
                return snapshot()
            }

            inFlightBytesTotal -= inFlightProgress.uploadedBytes
            completedFiles += 1
            completedBytes += inFlightProgress.fileSize
            return snapshot()
        }

        func markFailed(recordID: Int64) -> UploadProgressSnapshot {
            guard let inFlightProgress = inFlightByRecordID.removeValue(forKey: recordID) else {
                return snapshot()
            }

            inFlightBytesTotal -= inFlightProgress.uploadedBytes
            return snapshot()
        }

        private func snapshot() -> UploadProgressSnapshot {
            let uploadedBytes = min(totalBytes, max(completedBytes + inFlightBytesTotal, 0))
            return UploadProgressSnapshot(
                filesTotal: totalFiles,
                bytesTotal: totalBytes,
                filesUploaded: min(totalFiles, completedFiles),
                bytesUploaded: uploadedBytes
            )
        }
    }

    actor UploadThroughputTracker {
        private static let minimumSamplingInterval: TimeInterval = 0.4
        private static let smoothingFactor: Double = 0.2

        private var uploadedBytesByRecordID: [Int64: Int64] = [:]
        private var activeUploadRecordIDs: Set<Int64> = []
        private var sampleWindowTransferredBytes: Int64 = 0
        private var lastSampleTimestamp: Date?
        private var smoothedBytesPerSecond: Double = 0

        func observe(
            recordID: Int64,
            uploadedBytesForRecord: Int64,
            at timestamp: Date = Date()
        ) -> Double {
            let normalizedUploadedBytes = max(uploadedBytesForRecord, 0)
            let previousUploadedBytes = uploadedBytesByRecordID[recordID]
            activeUploadRecordIDs.insert(recordID)
            if lastSampleTimestamp == nil {
                lastSampleTimestamp = timestamp
            }

            let transferredDelta: Int64
            if let previousUploadedBytes {
                transferredDelta = max(0, normalizedUploadedBytes - previousUploadedBytes)
                uploadedBytesByRecordID[recordID] = max(previousUploadedBytes, normalizedUploadedBytes)
            } else {
                // The first progress callback can include resumed bytes from a prior run.
                uploadedBytesByRecordID[recordID] = normalizedUploadedBytes
                transferredDelta = 0
            }

            // Ignore zero-byte callbacks for throughput math; they represent state changes,
            // not network transfer, and would otherwise skew elapsed-time sampling.
            guard transferredDelta > 0 else {
                return smoothedBytesPerSecond
            }

            sampleWindowTransferredBytes += transferredDelta

            let elapsed = timestamp.timeIntervalSince(lastSampleTimestamp ?? timestamp)
            guard elapsed >= Self.minimumSamplingInterval else {
                return smoothedBytesPerSecond
            }

            let instantaneousBytesPerSecond = Double(sampleWindowTransferredBytes) / elapsed
            if smoothedBytesPerSecond <= 0 {
                smoothedBytesPerSecond = instantaneousBytesPerSecond
            } else {
                smoothedBytesPerSecond = (smoothedBytesPerSecond * (1 - Self.smoothingFactor))
                    + (instantaneousBytesPerSecond * Self.smoothingFactor)
            }

            self.lastSampleTimestamp = timestamp
            sampleWindowTransferredBytes = 0
            return smoothedBytesPerSecond
        }

        func markCompleted(recordID: Int64, at timestamp: Date = Date()) -> Double {
            finishActiveUpload(recordID: recordID, at: timestamp)
        }

        func markFailed(recordID: Int64, at timestamp: Date = Date()) -> Double {
            finishActiveUpload(recordID: recordID, at: timestamp)
        }

        private func finishActiveUpload(recordID: Int64, at timestamp: Date) -> Double {
            activeUploadRecordIDs.remove(recordID)
            let hadObservedProgress = uploadedBytesByRecordID.removeValue(forKey: recordID) != nil

            // Flush any unsampled transfer bytes so single-callback uploads still
            // contribute to the displayed throughput.
            if hadObservedProgress,
               activeUploadRecordIDs.isEmpty,
               sampleWindowTransferredBytes > 0,
               let lastSampleTimestamp
            {
                let elapsed = max(timestamp.timeIntervalSince(lastSampleTimestamp), Self.minimumSamplingInterval)
                let instantaneousBytesPerSecond = Double(sampleWindowTransferredBytes) / elapsed
                if smoothedBytesPerSecond <= 0 {
                    smoothedBytesPerSecond = instantaneousBytesPerSecond
                } else {
                    smoothedBytesPerSecond = (smoothedBytesPerSecond * (1 - Self.smoothingFactor))
                        + (instantaneousBytesPerSecond * Self.smoothingFactor)
                }
                sampleWindowTransferredBytes = 0
            }

            // Don't carry idle time into the next upload burst.
            if activeUploadRecordIDs.isEmpty {
                lastSampleTimestamp = nil
            }

            return smoothedBytesPerSecond
        }
    }

    private let scanner: FileScanner
    private let fileManager: FileManager
    private let databaseState: DatabaseState
    private let glacierClientFactory: GlacierClientFactory
    private let newSourceLayout: SourceKeyPrefix.NewSourceLayout
    private let computerName: @Sendable () -> String

    /// - Parameters:
    ///   - newSourceLayout: Where to put a source folder that has no bucket prefix yet. Folders backed up before
    ///     prefixes existed always keep the top-level layout; see `SourceKeyPrefix`.
    ///   - computerName: The Mac's name, used in new sources' bucket prefixes.
    init(
        newSourceLayout: SourceKeyPrefix.NewSourceLayout = .perSourceFolder,
        computerName: @escaping @Sendable () -> String = { SourceKeyPrefix.currentComputerName() },
        scanner: FileScanner = FileScanner(),
        fileManager: FileManager = .default,
        database: DatabaseService? = nil,
        databaseFactory: () throws -> DatabaseService = { try DatabaseService() },
        glacierClientFactory: @escaping GlacierClientFactory = { accessKey, secretKey, sessionToken, region, database in
            try GlacierClient(
                accessKey: accessKey,
                secretKey: secretKey,
                sessionToken: sessionToken,
                region: region,
                database: database
            )
        }
    ) {
        self.scanner = scanner
        self.fileManager = fileManager
        if let database {
            databaseState = .available(database)
        } else {
            do {
                databaseState = .available(try databaseFactory())
            } catch {
                databaseState = .unavailable(error.localizedDescription)
            }
        }
        self.glacierClientFactory = glacierClientFactory
        self.newSourceLayout = newSourceLayout
        self.computerName = computerName
    }

    var resolvedDatabaseService: DatabaseService? {
        guard case .available(let database) = databaseState else {
            return nil
        }
        return database
    }

    func run(job: BackupJob, settings: AppState.Settings) async throws {
        let sourceRoot = await MainActor.run { job.sourceRoot }
        let bucket = await MainActor.run { job.bucket }

        do {
            try validate(settings: settings, sourceRoot: sourceRoot, bucket: bucket)
            let database = try resolveDatabase()
            guard let runLock = try BackupRunLock.acquire(at: Self.runLockURL(for: database)) else {
                throw BackupEngineError.anotherBackupRunning
            }
            defer { runLock.release() }
            let glacierClient = try glacierClientFactory(
                settings.awsAccessKey,
                settings.awsSecretKey,
                settings.awsSessionToken.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty ? nil : settings.awsSessionToken,
                settings.awsRegion,
                database
            )
            // Before aborting stale uploads: a multipart upload in progress keeps a source in the top-level layout.
            try await assignSourceKeyPrefix(
                sourceRoot: sourceRoot,
                bucket: bucket,
                database: database,
                glacierClient: glacierClient
            )
            await glacierClient.abortStaleMultipartUploads(olderThan: Self.staleMultipartUploadThreshold)
            let versioningWarning = try await checkBucketVersioning(
                bucket: bucket,
                settings: settings,
                glacierClient: glacierClient
            )

            await MainActor.run {
                job.status = .scanning
                job.error = nil
                job.completedAt = nil
                job.filesTotal = 0
                job.filesUploaded = 0
                job.bytesTotal = 0
                job.bytesUploaded = 0
                job.discoveredFiles = 0
                job.discoveredBytes = 0
                job.setDiscoveryEstimate(fileCount: nil, byteCount: nil)
                job.uploadBytesPerSecond = 0
                job.isScanInProgress = true
                job.resetDeferredUploadTelemetry()
                job.warnings = []
                if let versioningWarning {
                    job.addWarning(versioningWarning)
                }
            }

            try Task.checkCancellation()
            let exclusions = ExclusionMatcher(patterns: settings.excludePatterns)
            let sourceRootURL = URL(fileURLWithPath: sourceRoot, isDirectory: true)
            let discoveryEstimate: FileScanner.InventoryStats?
            do {
                discoveryEstimate = try scanner.inventoryStats(
                    sourceRoot: sourceRoot,
                    includeHiddenFiles: settings.includeHiddenFiles,
                    exclusions: exclusions,
                    abortCheck: { try Task.checkCancellation() }
                )
            } catch is CancellationError {
                throw CancellationError()
            } catch {
                discoveryEstimate = nil
            }
            if let discoveryEstimate {
                await MainActor.run {
                    job.setDiscoveryEstimate(
                        fileCount: discoveryEstimate.fileCount,
                        byteCount: discoveryEstimate.totalBytes
                    )
                }
            }

            let progressTracker = UploadProgressTracker()
            let uploadThroughputTracker = UploadThroughputTracker()
            let remoteAuditUploadedBefore = Date()

            let scanToken = try database.beginScan(for: sourceRoot)
            let pendingPlanChannel = makePendingPlanStreamChannel()
            let maxBufferedPendingPlans = Self.resolvedMaxBufferedPendingPlans(settings: settings)
            let pendingPlanBackpressureGate = PendingPlanBackpressureGate(
                maxBufferedPlans: maxBufferedPendingPlans
            )
            let uploadLoopFailureSignal = UploadLoopFailureSignal()
            let deferredUploadFailureTracker = DeferredUploadFailureTracker()
            let scanIssues = ScanIssueCollector()
            let keyConflicts = KeyConflictCollector()
            let remoteAuditTracker = RemoteAuditTracker()

            let uploadLoopTask = Task {
                do {
                    try await self.uploadPendingPlansFromStream(
                        pendingPlanStream: pendingPlanChannel.stream,
                        sourceRoot: sourceRoot,
                        sourceRootURL: sourceRootURL,
                        bucket: bucket,
                        settings: settings,
                        database: database,
                        glacierClient: glacierClient,
                        job: job,
                        progressTracker: progressTracker,
                        throughputTracker: uploadThroughputTracker,
                        backpressureGate: pendingPlanBackpressureGate,
                        deferredFailureTracker: deferredUploadFailureTracker
                    )
                } catch {
                    uploadLoopFailureSignal.record(error)
                    throw error
                }
            }

            do {
                try await withTaskCancellationHandler(
                    operation: {
                        var scannedBatch: [FileRecord] = []
                        scannedBatch.reserveCapacity(Self.scanSyncBatchSize)
                        var didFlushInitialBatch = false
                        var discoveredFileCount = 0
                        var discoveredByteCount: Int64 = 0
                        let initialFlushBatchSize = max(1, min(Self.scanSyncBatchSize, settings.maxConcurrentFileUploads))

                        try await scanner.scanMetadata(
                            sourceRoot: sourceRoot,
                            includeHiddenFiles: settings.includeHiddenFiles,
                            exclusions: exclusions,
                            issues: scanIssues
                        ) { record in
                            try Task.checkCancellation()
                            try uploadLoopFailureSignal.throwIfFailed()
                            discoveredFileCount += 1
                            discoveredByteCount += max(record.fileSize, 0)
                            if discoveredFileCount % Self.discoveryProgressUpdateBatchSize == 0 {
                                await MainActor.run {
                                    job.markDiscovered(
                                        fileCount: discoveredFileCount,
                                        byteCount: discoveredByteCount
                                    )
                                }
                            }
                            scannedBatch.append(record)

                            let shouldFlushBatch =
                                scannedBatch.count >= Self.scanSyncBatchSize ||
                                (!didFlushInitialBatch && scannedBatch.count >= initialFlushBatchSize)
                            if shouldFlushBatch {
                                let pendingPlans = try self.makePendingPlansForScannedBatch(
                                    scannedBatch,
                                    sourceRoot: sourceRoot,
                                    scanToken: scanToken,
                                    sourceRootURL: sourceRootURL,
                                    bucket: bucket,
                                    database: database,
                                    keyConflicts: keyConflicts
                                )
                                scannedBatch.removeAll(keepingCapacity: true)
                                didFlushInitialBatch = true
                                try await self.enqueuePendingPlans(
                                    pendingPlans,
                                    into: pendingPlanChannel,
                                    backpressureGate: pendingPlanBackpressureGate,
                                    uploadLoopFailureSignal: uploadLoopFailureSignal
                                )
                            }
                        }
                        await MainActor.run {
                            job.markDiscovered(fileCount: discoveredFileCount, byteCount: discoveredByteCount)
                            job.markScanCompleted()
                        }
                        try Task.checkCancellation()
                        try uploadLoopFailureSignal.throwIfFailed()

                        // An unreadable source folder looks like an empty one. Stop before finishScan,
                        // which would otherwise forget every file in the inventory.
                        if let rootUnreadableReason = scanIssues.rootUnreadable {
                            throw BackupEngineError.sourceUnreadable(path: sourceRoot, reason: rootUnreadableReason)
                        }
                        if let scanIssueSummary = scanIssues.summary() {
                            await MainActor.run {
                                job.addWarning(scanIssueSummary)
                            }
                        }

                        if !scannedBatch.isEmpty {
                            let pendingPlans = try makePendingPlansForScannedBatch(
                                scannedBatch,
                                sourceRoot: sourceRoot,
                                scanToken: scanToken,
                                sourceRootURL: sourceRootURL,
                                bucket: bucket,
                                database: database,
                                keyConflicts: keyConflicts
                            )
                            try await enqueuePendingPlans(
                                pendingPlans,
                                into: pendingPlanChannel,
                                backpressureGate: pendingPlanBackpressureGate,
                                uploadLoopFailureSignal: uploadLoopFailureSignal
                            )
                        }

                        try database.finishScan(for: sourceRoot, scanToken: scanToken)
                        try await validateUploadedFilesOnRemote(
                            sourceRoot: sourceRoot,
                            bucket: bucket,
                            sourceRootURL: sourceRootURL,
                            uploadedBefore: remoteAuditUploadedBefore,
                            database: database,
                            glacierClient: glacierClient,
                            auditTracker: remoteAuditTracker,
                            keyConflicts: keyConflicts,
                            onPendingPlansBatch: { pendingPlans in
                                try await self.enqueuePendingPlans(
                                    pendingPlans,
                                    into: pendingPlanChannel,
                                    backpressureGate: pendingPlanBackpressureGate,
                                    uploadLoopFailureSignal: uploadLoopFailureSignal
                                )
                            }
                        )
                        if let auditWarning = await remoteAuditTracker.warning() {
                            await MainActor.run {
                                job.addWarning(auditWarning)
                            }
                        }
                        if let keyConflictSummary = keyConflicts.summary() {
                            await MainActor.run {
                                job.addWarning(keyConflictSummary)
                            }
                        }
                        try Task.checkCancellation()
                        try uploadLoopFailureSignal.throwIfFailed()
                        pendingPlanChannel.continuation.finish()
                        await afterAllUploadsScheduled?()
                        try await uploadLoopTask.value
                        if let deferredSummary = await deferredUploadFailureTracker.summary() {
                            let pendingCount = try database.pendingFileCount(for: sourceRoot)
                            if pendingCount > 0 {
                                await MainActor.run {
                                    job.setDeferredUploadPendingFiles(pendingCount)
                                    job.markDeferredRetryPassCompleted()
                                }
                                throw BackupEngineError.uploadsDeferred(
                                    pendingCount: pendingCount,
                                    firstErrorDescription: deferredSummary.firstErrorDescription
                                )
                            }
                        }
                    },
                    onCancel: {
                        Task {
                            await pendingPlanBackpressureGate.cancel()
                        }
                        uploadLoopTask.cancel()
                        pendingPlanChannel.continuation.finish(throwing: CancellationError())
                    }
                )
            } catch {
                await pendingPlanBackpressureGate.cancel()
                uploadLoopTask.cancel()
                pendingPlanChannel.continuation.finish(throwing: error)
                _ = try? await uploadLoopTask.value
                throw error
            }

            await MainActor.run {
                job.setUploadRate(bytesPerSecond: 0)
                job.markCompleted()
            }
        } catch is CancellationError {
            await MainActor.run {
                job.setUploadRate(bytesPerSecond: 0)
                job.markFailed("Backup canceled")
            }
            throw CancellationError()
        } catch {
            await MainActor.run {
                job.setUploadRate(bytesPerSecond: 0)
                job.markFailed(error.localizedDescription)
            }
            throw error
        }
    }

    /// Chooses the source's bucket folder on its first backup and stores it, so every later run uses the same
    /// one. A candidate that already has objects in the bucket (from another Mac sharing it, or an older
    /// top-level backup) is skipped for the next `-2`, `-3`, ... name.
    private func assignSourceKeyPrefix(
        sourceRoot: String,
        bucket: String,
        database: DatabaseService,
        glacierClient: GlacierClient
    ) async throws {
        let name = computerName()
        var rejected: Set<String> = []
        if let existing = try database.sourceKeyPrefix(for: sourceRoot) {
            // Until this source has started uploading into its folder in this bucket (a new bucket, or an earlier
            // run that failed before uploading anything), make sure nothing else (another Mac, for example) stores
            // files there.
            if !existing.isEmpty,
               try !database.hasSourceUploadedToBucket(sourceRoot, bucket: bucket),
               try await glacierClient.hasObjects(underPrefix: existing, bucket: bucket) {
                throw BackupEngineError.bucketFolderTaken(prefix: existing, bucket: bucket)
            }
        } else {
            while true {
                let candidate = try database.proposeSourceKeyPrefix(
                    for: sourceRoot,
                    layout: newSourceLayout,
                    computerName: name,
                    rejecting: rejected
                )
                guard !candidate.isEmpty,
                      try await glacierClient.hasObjects(underPrefix: candidate, bucket: bucket) else {
                    break
                }
                rejected.insert(candidate)
            }
        }
        _ = try database.assignSourceKeyPrefix(
            for: sourceRoot,
            bucket: bucket,
            layout: newSourceLayout,
            computerName: name,
            rejecting: rejected
        )
    }

    static func runLockURL(for database: DatabaseService) -> URL {
        database.databaseURL.deletingLastPathComponent()
            .appendingPathComponent(database.databaseURL.lastPathComponent + ".backup.lock")
    }

    private func resolveDatabase() throws -> DatabaseService {
        switch databaseState {
        case .available(let database):
            return database
        case .unavailable(let message):
            throw BackupEngineError.databaseUnavailable(message)
        }
    }

    private func makePendingPlansForScannedBatch(
        _ scannedBatch: [FileRecord],
        sourceRoot: String,
        scanToken: String,
        sourceRootURL: URL,
        bucket: String,
        database: DatabaseService,
        keyConflicts: KeyConflictCollector
    ) throws -> [PendingUploadPlan] {
        let pendingFiles = try database.syncScannedFilesBatch(
            scannedBatch,
            for: sourceRoot,
            scanToken: scanToken
        )
        return try makeUploadPlans(
            pendingFiles: pendingFiles,
            sourceRootURL: sourceRootURL,
            bucket: bucket,
            database: database,
            keyConflicts: keyConflicts
        )
    }

    private func uploadPendingPlansFromStream(
        pendingPlanStream: AsyncThrowingStream<[PendingUploadPlan], Error>,
        sourceRoot: String,
        sourceRootURL: URL,
        bucket: String,
        settings: AppState.Settings,
        database: DatabaseService,
        glacierClient: GlacierClient,
        job: BackupJob,
        progressTracker: UploadProgressTracker,
        throughputTracker: UploadThroughputTracker,
        backpressureGate: PendingPlanBackpressureGate,
        deferredFailureTracker: DeferredUploadFailureTracker
    ) async throws {
        for try await plans in pendingPlanStream {
            try Task.checkCancellation()
            do {
                try await uploadPendingFiles(
                    plans: plans,
                    bucket: bucket,
                    settings: settings,
                    database: database,
                    glacierClient: glacierClient,
                    job: job,
                    progressTracker: progressTracker,
                    throughputTracker: throughputTracker
                )
                if await deferredFailureTracker.summary() != nil {
                    await refreshDeferredPendingCount(
                        sourceRoot: sourceRoot,
                        database: database,
                        job: job
                    )
                }
                await backpressureGate.release(slots: plans.count)
            } catch {
                await backpressureGate.release(slots: plans.count)
                if Self.shouldDeferUploadFailure(error) {
                    await recordDeferredUploadFailure(
                        error,
                        sourceRoot: sourceRoot,
                        database: database,
                        job: job,
                        deferredFailureTracker: deferredFailureTracker
                    )
                    continue
                }
                throw error
            }
        }

        if await deferredFailureTracker.summary() != nil {
            await MainActor.run {
                job.markDeferredRetryPassStarted()
            }
            do {
                try await retryDeferredPendingUploads(
                    sourceRoot: sourceRoot,
                    sourceRootURL: sourceRootURL,
                    bucket: bucket,
                    settings: settings,
                    database: database,
                    glacierClient: glacierClient,
                    job: job,
                    progressTracker: progressTracker,
                    throughputTracker: throughputTracker,
                    deferredFailureTracker: deferredFailureTracker
                )
                await refreshDeferredPendingCount(
                    sourceRoot: sourceRoot,
                    database: database,
                    job: job
                )
                await MainActor.run {
                    job.markDeferredRetryPassCompleted()
                }
            } catch {
                await MainActor.run {
                    job.markDeferredRetryPassCompleted()
                }
                throw error
            }
        }
    }

    private func retryDeferredPendingUploads(
        sourceRoot: String,
        sourceRootURL: URL,
        bucket: String,
        settings: AppState.Settings,
        database: DatabaseService,
        glacierClient: GlacierClient,
        job: BackupJob,
        progressTracker: UploadProgressTracker,
        throughputTracker: UploadThroughputTracker,
        deferredFailureTracker: DeferredUploadFailureTracker
    ) async throws {
        var lastRelativePath: String?

        while true {
            try Task.checkCancellation()
            let pendingFiles = try database.pendingFiles(
                for: sourceRoot,
                afterRelativePath: lastRelativePath,
                limit: Self.remoteAuditBatchSize
            )

            guard !pendingFiles.isEmpty else {
                return
            }

            let batchFirstRelativePath = pendingFiles.first?.relativePath
            let batchLastRelativePath = pendingFiles.last?.relativePath
            let retryPlans = try makeUploadPlans(
                pendingFiles: pendingFiles,
                sourceRootURL: sourceRootURL,
                bucket: bucket,
                database: database
            )

            guard !retryPlans.isEmpty else {
                lastRelativePath = batchLastRelativePath
                continue
            }

            do {
                try await uploadPendingFiles(
                    plans: retryPlans,
                    bucket: bucket,
                    settings: settings,
                    database: database,
                    glacierClient: glacierClient,
                    job: job,
                    progressTracker: progressTracker,
                    throughputTracker: throughputTracker
                )
                await refreshDeferredPendingCount(
                    sourceRoot: sourceRoot,
                    database: database,
                    job: job
                )
                lastRelativePath = batchLastRelativePath
            } catch {
                if Self.shouldDeferUploadFailure(error) {
                    await recordDeferredUploadFailure(
                        error,
                        sourceRoot: sourceRoot,
                        database: database,
                        job: job,
                        deferredFailureTracker: deferredFailureTracker
                    )
                    let pendingPlansAfterFailure = try pendingRetryPlansStillPending(
                        retryPlans,
                        database: database
                    )
                    guard !pendingPlansAfterFailure.isEmpty else {
                        lastRelativePath = batchLastRelativePath
                        continue
                    }

                    if let batchFirstRelativePath,
                       pendingPlansAfterFailure.first?.relativePath == batchFirstRelativePath,
                       let firstPendingPlan = pendingPlansAfterFailure.first {
                        do {
                            try await uploadPendingFiles(
                                plans: [firstPendingPlan],
                                bucket: bucket,
                                settings: settings,
                                database: database,
                                glacierClient: glacierClient,
                                job: job,
                                progressTracker: progressTracker,
                                throughputTracker: throughputTracker
                            )
                        } catch {
                            if Self.shouldDeferUploadFailure(error) {
                                await recordDeferredUploadFailure(
                                    error,
                                    sourceRoot: sourceRoot,
                                    database: database,
                                    job: job,
                                    deferredFailureTracker: deferredFailureTracker
                                )
                            } else {
                                throw error
                            }
                        }
                    }

                    // Move past the first path in this batch so a persistent failure does not
                    // starve sibling files that were canceled when concurrency was bounded.
                    lastRelativePath = batchFirstRelativePath
                    continue
                }
                throw error
            }
        }
    }

    private func pendingRetryPlansStillPending(
        _ plans: [PendingUploadPlan],
        database: DatabaseService
    ) throws -> [PendingUploadPlan] {
        var pendingPlans: [PendingUploadPlan] = []
        pendingPlans.reserveCapacity(plans.count)

        for plan in plans {
            guard let storedRecord = try database.fetchFile(id: plan.recordID) else {
                continue
            }
            if storedRecord.uploadedAt == nil {
                pendingPlans.append(plan)
            }
        }

        return pendingPlans
    }

    private func recordDeferredUploadFailure(
        _ error: Error,
        sourceRoot: String,
        database: DatabaseService,
        job: BackupJob,
        deferredFailureTracker: DeferredUploadFailureTracker
    ) async {
        await deferredFailureTracker.record(error)
        let pendingCount = (try? database.pendingFileCount(for: sourceRoot)) ?? 0
        await MainActor.run {
            job.markDeferredUploadFailure(error.localizedDescription, pendingFiles: pendingCount)
        }
    }

    private func refreshDeferredPendingCount(
        sourceRoot: String,
        database: DatabaseService,
        job: BackupJob
    ) async {
        let pendingCount = (try? database.pendingFileCount(for: sourceRoot)) ?? 0
        await MainActor.run {
            job.setDeferredUploadPendingFiles(pendingCount)
        }
    }

    private func enqueuePendingPlans(
        _ plans: [PendingUploadPlan],
        into channel: PendingPlanStreamChannel,
        backpressureGate: PendingPlanBackpressureGate,
        uploadLoopFailureSignal: UploadLoopFailureSignal
    ) async throws {
        guard !plans.isEmpty else {
            return
        }

        let chunkSize = max(1, await backpressureGate.maxReservableSlotsPerBatch)
        var nextChunkStart = plans.startIndex
        while nextChunkStart < plans.endIndex {
            try uploadLoopFailureSignal.throwIfFailed()

            let nextChunkEnd = min(nextChunkStart + chunkSize, plans.endIndex)
            let chunk = Array(plans[nextChunkStart..<nextChunkEnd])
            var didReserveSlots = false

            do {
                try await backpressureGate.reserve(
                    slots: chunk.count,
                    whileWaiting: {
                        try uploadLoopFailureSignal.throwIfFailed()
                    }
                )
                didReserveSlots = true
                try uploadLoopFailureSignal.throwIfFailed()

                let yieldResult = channel.continuation.yield(chunk)
                if case .terminated = yieldResult {
                    throw CancellationError()
                }
            } catch {
                if didReserveSlots {
                    await backpressureGate.release(slots: chunk.count)
                }
                try uploadLoopFailureSignal.throwIfFailed()
                throw error
            }

            nextChunkStart = nextChunkEnd
        }
    }

    private static func resolvedMaxBufferedPendingPlans(settings: AppState.Settings) -> Int {
        let defaultBufferSize = max(
            scanSyncBatchSize * 2,
            max(1, settings.maxConcurrentFileUploads) * scanSyncBatchSize
        )

        if let configuredBufferedPendingPlans = settings.maxBufferedPendingPlans {
            return max(scanSyncBatchSize, configuredBufferedPendingPlans)
        }

        guard
            let rawOverrideValue = ProcessInfo.processInfo.environment[pendingPlanBufferOverrideEnvironmentKey],
            let parsedOverrideValue = Int(rawOverrideValue)
        else {
            return defaultBufferSize
        }

        // Buffer size must be able to hold at least one full scan batch to avoid enqueue deadlocks.
        return max(scanSyncBatchSize, parsedOverrideValue)
    }

    static func effectiveMultipartPartConcurrency(
        requestedPartConcurrency: Int,
        fileConcurrency: Int
    ) -> Int {
        let normalizedFileConcurrency = max(1, fileConcurrency)
        let normalizedRequestedPartConcurrency = max(1, requestedPartConcurrency)
        // Keep aggregate multipart workers bounded so high file and part concurrency
        // does not exhaust launchd's common per-process file descriptor limits.
        let maxPerFileByAggregateLimit = max(1, maximumAggregateMultipartWorkers / normalizedFileConcurrency)
        return min(normalizedRequestedPartConcurrency, maxPerFileByAggregateLimit)
    }

    private func makePendingPlanStreamChannel() -> PendingPlanStreamChannel {
        var continuation: AsyncThrowingStream<[PendingUploadPlan], Error>.Continuation?
        let stream = AsyncThrowingStream<[PendingUploadPlan], Error> { streamContinuation in
            continuation = streamContinuation
        }

        guard let continuation else {
            fatalError("Failed to initialize pending upload plan stream.")
        }

        return PendingPlanStreamChannel(
            stream: stream,
            continuation: continuation
        )
    }

    private func makeUploadPlans(
        pendingFiles: [FileRecord],
        sourceRootURL: URL,
        bucket: String,
        database: DatabaseService,
        keyConflicts: KeyConflictCollector? = nil
    ) throws -> [PendingUploadPlan] {
        let orderedPendingFiles = pendingFiles.sorted { lhs, rhs in
            lhs.relativePath < rhs.relativePath
        }

        var plans: [PendingUploadPlan] = []
        plans.reserveCapacity(orderedPendingFiles.count)
        var keyPrefixCache: [String: String] = [:]
        var otherPrefixesCache: [String: [String]] = [:]

        for record in orderedPendingFiles {
            try Task.checkCancellation()
            guard let recordID = record.id else {
                throw BackupEngineError.missingFileRecordID(record.relativePath)
            }

            let localFileURL = sourceRootURL.appendingPathComponent(record.relativePath)
            guard let resolvedSHA256 = try resolvedPendingPlanSHA256(
                for: record,
                localFileURL: localFileURL,
                database: database
            ) else {
                continue
            }
            let objectKey = try Self.objectKey(for: record, database: database, prefixCache: &keyPrefixCache)
            // A top-level source could gain a path that is another source's bucket folder. Leave such files
            // pending rather than overwrite the other source's objects.
            if try Self.sourcePrefix(for: record.sourcePath, database: database, prefixCache: &keyPrefixCache).isEmpty {
                let otherPrefixes: [String]
                if let cached = otherPrefixesCache[record.sourcePath] {
                    otherPrefixes = cached
                } else {
                    otherPrefixes = try database.otherSourceKeyPrefixes(excluding: record.sourcePath, bucket: bucket)
                    otherPrefixesCache[record.sourcePath] = otherPrefixes
                }
                if otherPrefixes.contains(where: { SourceKeyPrefix.key(objectKey, isInside: $0) }) {
                    keyConflicts?.record(relativePath: record.relativePath)
                    continue
                }
            }
            plans.append(
                PendingUploadPlan(
                    recordID: recordID,
                    relativePath: record.relativePath,
                    localPath: localFileURL.path,
                    objectKey: objectKey,
                    fileSize: max(record.fileSize, 0),
                    sha256: resolvedSHA256
                )
            )
        }

        return plans
    }

    private func resolvedPendingPlanSHA256(
        for record: FileRecord,
        localFileURL: URL,
        database: DatabaseService
    ) throws -> String? {
        let normalizedSHA256 = record.sha256.trimmingCharacters(in: .whitespacesAndNewlines)
        if !normalizedSHA256.isEmpty {
            return normalizedSHA256
        }

        guard fileManager.fileExists(atPath: localFileURL.path) else {
            return nil
        }

        let computedSHA256: String
        do {
            computedSHA256 = try scanner.sha256Hex(for: localFileURL)
        } catch is CancellationError {
            throw CancellationError()
        } catch {
            return nil
        }
        guard let recordID = record.id else {
            throw BackupEngineError.missingFileRecordID(record.relativePath)
        }
        try database.updateFileSHA256(id: recordID, sha256: computedSHA256)
        return computedSHA256
    }

    private func uploadPendingFiles(
        plans: [PendingUploadPlan],
        bucket: String,
        settings: AppState.Settings,
        database: DatabaseService,
        glacierClient: GlacierClient,
        job: BackupJob,
        progressTracker: UploadProgressTracker,
        throughputTracker: UploadThroughputTracker
    ) async throws {
        guard !plans.isEmpty else {
            return
        }

        let fileConcurrency = max(1, min(settings.maxConcurrentFileUploads, plans.count))
        let multipartPartConcurrency = Self.effectiveMultipartPartConcurrency(
            requestedPartConcurrency: settings.maxConcurrentMultipartPartUploads,
            fileConcurrency: fileConcurrency
        )
        let completedPlanTracker = CompletedPlanTracker()
        let uploadBatchFailureSignal = UploadBatchFailureSignal()

        let registeredSnapshot = await progressTracker.register(plans: plans)
        await MainActor.run {
            Self.applyProgressSnapshot(registeredSnapshot, to: job)
        }

        do {
            try await BoundedTaskRunner.run(
                inputs: plans,
                maxConcurrentTasks: fileConcurrency,
                operation: { [self] plan in
                    do {
                        let remoteValidation = try await self.preflightRemoteValidation(
                            for: plan,
                            bucket: bucket,
                            glacierClient: glacierClient
                        )

                        switch remoteValidation {
                        case .valid:
                            return plan
                        case .missing, .mismatch, .inaccessible:
                            try database.confirmSourceBucket(forFileRecord: plan.recordID, bucket: bucket)
                            _ = try await glacierClient.uploadFile(
                                localPath: plan.localPath,
                                bucket: bucket,
                                key: plan.objectKey,
                                storageClass: FileRecord.deepArchiveStorageClass,
                                fileRecordId: plan.recordID,
                                multipartPartConcurrency: multipartPartConcurrency
                            ) { uploadedBytesForCurrentFile in
                                let snapshot = await progressTracker.update(
                                    recordID: plan.recordID,
                                    uploadedBytes: uploadedBytesForCurrentFile
                                )
                                let uploadBytesPerSecond = await throughputTracker.observe(
                                    recordID: plan.recordID,
                                    uploadedBytesForRecord: uploadedBytesForCurrentFile
                                )
                                await MainActor.run {
                                    Self.applyProgressSnapshot(snapshot, to: job)
                                    job.setUploadRate(bytesPerSecond: uploadBytesPerSecond)
                                }
                            }
                            return plan
                        }
                    } catch {
                        uploadBatchFailureSignal.record(error, isDeferable: Self.shouldDeferUploadFailure(error))
                        throw error
                    }
                },
                onSuccess: { completedPlan in
                    do {
                        // Persist each completion immediately so interrupted runs remain resume-safe.
                        try database.markUploaded(id: completedPlan.recordID, glacierKey: completedPlan.objectKey)

                        let snapshot = await progressTracker.markCompleted(recordID: completedPlan.recordID)
                        let uploadBytesPerSecond = await throughputTracker.markCompleted(recordID: completedPlan.recordID)
                        await MainActor.run {
                            Self.applyProgressSnapshot(snapshot, to: job)
                            job.setUploadRate(bytesPerSecond: uploadBytesPerSecond)
                        }
                        await completedPlanTracker.markCompleted(recordID: completedPlan.recordID)
                    } catch {
                        uploadBatchFailureSignal.record(error, isDeferable: false)
                        throw error
                    }
                }
            )
        } catch {
            let incompleteRecordIDs = await completedPlanTracker.incompleteRecordIDs(from: plans)
            if !incompleteRecordIDs.isEmpty {
                var latestSnapshot: UploadProgressSnapshot?
                var latestUploadRate: Double?
                for recordID in incompleteRecordIDs {
                    latestSnapshot = await progressTracker.markFailed(recordID: recordID)
                    latestUploadRate = await throughputTracker.markFailed(recordID: recordID)
                }

                if let latestSnapshot, let latestUploadRate {
                    await MainActor.run {
                        Self.applyProgressSnapshot(latestSnapshot, to: job)
                        job.setUploadRate(bytesPerSecond: latestUploadRate)
                    }
                }
            }
            if let nonDeferableError = uploadBatchFailureSignal.nonDeferableError() {
                throw nonDeferableError
            }
            throw error
        }
    }

    private func validateUploadedFilesOnRemote(
        sourceRoot: String,
        bucket: String,
        sourceRootURL: URL,
        uploadedBefore: Date,
        database: DatabaseService,
        glacierClient: GlacierClient,
        auditTracker: RemoteAuditTracker? = nil,
        keyConflicts: KeyConflictCollector? = nil,
        onPendingPlansBatch: (([PendingUploadPlan]) async throws -> Void)? = nil
    ) async throws {
        var lastRelativePath: String?
        let notVerifiedSince = Date().addingTimeInterval(-Self.remoteAuditInterval)
        // A top-level source must not re-upload into another source's folder in this bucket. That can happen
        // when the top-level source switches to a bucket where that folder already belongs to someone else.
        let otherPrefixes: [String] = try database.sourceKeyPrefix(for: sourceRoot)?.isEmpty == true
            ? database.otherSourceKeyPrefixes(excluding: sourceRoot, bucket: bucket)
            : []

        while true {
            let uploadedFiles = try database.uploadedFiles(
                for: sourceRoot,
                afterRelativePath: lastRelativePath,
                limit: Self.remoteAuditBatchSize,
                uploadedBefore: uploadedBefore,
                notVerifiedSince: notVerifiedSince,
                verifiedInBucket: bucket
            )

            guard !uploadedFiles.isEmpty else {
                return
            }

            lastRelativePath = uploadedFiles.last?.relativePath

            var keyPrefixCache: [String: String] = [:]
            let auditTargets = try uploadedFiles.compactMap { record -> PendingUploadPlan? in
                guard let recordID = record.id else {
                    return nil
                }
                let localFileURL = sourceRootURL.appendingPathComponent(record.relativePath)
                let objectKey = try Self.objectKey(for: record, database: database, prefixCache: &keyPrefixCache)
                if otherPrefixes.contains(where: { SourceKeyPrefix.key(objectKey, isInside: $0) }) {
                    keyConflicts?.record(relativePath: record.relativePath)
                    return nil
                }
                return PendingUploadPlan(
                    recordID: recordID,
                    relativePath: record.relativePath,
                    localPath: localFileURL.path,
                    objectKey: objectKey,
                    fileSize: max(record.fileSize, 0),
                    sha256: record.sha256
                )
            }

            guard !auditTargets.isEmpty else {
                continue
            }

            let auditTargetsByRecordID = Dictionary(uniqueKeysWithValues: auditTargets.map { ($0.recordID, $0) })
            var pendingPlansFromBatch: [PendingUploadPlan] = []
            var verifiedRecordIDs: [Int64] = []

            try await BoundedTaskRunner.run(
                inputs: auditTargets,
                maxConcurrentTasks: min(Self.remoteValidationConcurrency, auditTargets.count),
                operation: { [self] target in
                    let result = try await self.preflightRemoteValidation(
                        for: target,
                        bucket: bucket,
                        glacierClient: glacierClient
                    )
                    return RemoteValidationOutcome(recordID: target.recordID, result: result)
                },
                onSuccess: { outcome in
                    switch outcome.result {
                    case .valid:
                        verifiedRecordIDs.append(outcome.recordID)
                    case .inaccessible:
                        // Usually the IAM policy lacks s3:GetObject or s3:ListBucket, so the
                        // check can't tell whether the backup copy still exists. Report it.
                        await auditTracker?.recordInaccessible()
                    case .missing, .mismatch:
                        try database.markPending(id: outcome.recordID)
                        if let pendingPlan = auditTargetsByRecordID[outcome.recordID] {
                            pendingPlansFromBatch.append(pendingPlan)
                        }
                    }
                }
            )

            try database.markRemoteVerified(ids: verifiedRecordIDs, bucket: bucket)

            if !pendingPlansFromBatch.isEmpty {
                let orderedPendingPlans = pendingPlansFromBatch.sorted { lhs, rhs in
                    lhs.relativePath.localizedStandardCompare(rhs.relativePath) == .orderedAscending
                }
                try await onPendingPlansBatch?(orderedPendingPlans)
            }
        }
    }

    private func preflightRemoteValidation(
        for plan: PendingUploadPlan,
        bucket: String,
        glacierClient: GlacierClient
    ) async throws -> RemoteObjectValidationResult {
        do {
            return try await glacierClient.validateRemoteObject(
                bucket: bucket,
                key: plan.objectKey,
                expectedSize: plan.fileSize,
                expectedSHA256: plan.sha256
            )
        } catch is CancellationError {
            throw CancellationError()
        } catch let error as GlacierClientError {
            if case .s3OperationFailed = error {
                return .inaccessible
            }
            throw error
        }
    }

    private static func shouldDeferUploadFailure(_ error: Error) -> Bool {
        if error is CancellationError {
            return false
        }

        guard let glacierError = error as? GlacierClientError else {
            return false
        }

        switch glacierError {
        case .s3OperationFailed(_, let underlying):
            if isNonDeferableGlacierError(underlying) {
                return false
            }

            if let statusCode = s3StatusCode(from: underlying) {
                // Auth and hard access failures should stop immediately.
                if statusCode == 401 || statusCode == 403 || statusCode == 404 {
                    return false
                }

                // Some auth expiry/service-side client errors can surface as HTTP 400.
                if statusCode == 400, isLikelyAuthenticationFailure(underlying) {
                    return false
                }
            }
            return true
        case .invalidCredentials:
            return false
        case .invalidRegion,
                .invalidBucket,
                .invalidObjectKey,
                .fileNotFound,
                .unreadableFile,
                .unsupportedStorageClass,
                .missingMultipartUploadID,
                .missingMultipartETag,
                .incompleteFileRead:
            return false
        case .fileChangedDuringUpload:
            // Retried later in this run (or the next one) with a fresh hash.
            return true
        }
    }

    private static func isNonDeferableGlacierError(_ error: Error) -> Bool {
        guard let glacierError = error as? GlacierClientError else {
            return false
        }

        switch glacierError {
        case .s3OperationFailed(_, let nestedUnderlying):
            return isNonDeferableGlacierError(nestedUnderlying)
        case .invalidCredentials,
                .invalidRegion,
                .invalidBucket,
                .invalidObjectKey,
                .fileNotFound,
                .unreadableFile,
                .unsupportedStorageClass,
                .missingMultipartUploadID,
                .missingMultipartETag,
                .incompleteFileRead:
            return true
        case .fileChangedDuringUpload:
            return false
        }
    }

    private static func s3StatusCode(from error: Error) -> Int? {
        (error as? any HTTPError)?.httpResponse.statusCode.rawValue
    }

    private static func isLikelyAuthenticationFailure(_ error: Error) -> Bool {
        if let awsServiceErrorCode = normalizedAWSServiceErrorCode(from: error),
           isAuthenticationErrorCode(awsServiceErrorCode) {
            return true
        }

        let nsError = error as NSError
        let combinedDescription = [
            nsError.localizedDescription,
            String(describing: error),
            String(reflecting: error)
        ]
            .joined(separator: " ")
            .lowercased()

        let authMarkers = [
            "expiredtoken",
            "token has expired",
            "expired token",
            "invalidtoken",
            "invalid security token",
            "invalidclienttokenid",
            "unrecognizedclientexception",
            "signaturedoesnotmatch",
            "requestexpired",
            "invalidaccesskeyid"
        ]

        return authMarkers.contains { combinedDescription.contains($0) }
    }

    private static func normalizedAWSServiceErrorCode(from error: Error) -> String? {
        guard let serviceError = error as? any AWSServiceError else {
            return nil
        }

        guard let rawCode = serviceError.errorCode?.trimmingCharacters(in: .whitespacesAndNewlines),
              !rawCode.isEmpty
        else {
            return nil
        }

        let preColonCode = rawCode.split(separator: ":", maxSplits: 1, omittingEmptySubsequences: false).first.map(String.init) ?? rawCode
        let namespacedCode = preColonCode.split(separator: "#").last.map(String.init) ?? preColonCode
        return normalizedToken(namespacedCode)
    }

    private static func isAuthenticationErrorCode(_ normalizedCode: String) -> Bool {
        let authCodes: Set<String> = [
            "expiredtoken",
            "invalidtoken",
            "invalidsecuritytoken",
            "invalidclienttokenid",
            "unrecognizedclientexception",
            "signaturedoesnotmatch",
            "requestexpired",
            "invalidaccesskeyid",
            "authorizationheadermalformed"
        ]

        return authCodes.contains(normalizedCode)
    }

    private static func normalizedToken(_ rawValue: String) -> String {
        rawValue
            .lowercased()
            .filter { $0.isLetter || $0.isNumber }
    }

    @MainActor
    static func applyMonotonicProgress(
        filesUploaded: Int,
        bytesUploaded: Int64,
        to job: BackupJob
    ) {
        let boundedFiles = min(max(filesUploaded, 0), job.filesTotal)
        let boundedBytes = min(max(bytesUploaded, 0), job.bytesTotal)
        job.filesUploaded = max(job.filesUploaded, boundedFiles)
        job.bytesUploaded = max(job.bytesUploaded, boundedBytes)
    }

    @MainActor
    private static func applyProgressSnapshot(
        _ snapshot: UploadProgressSnapshot,
        to job: BackupJob
    ) {
        let nextFilesTotal = max(job.filesTotal, max(snapshot.filesTotal, 0))
        let nextBytesTotal = max(job.bytesTotal, max(snapshot.bytesTotal, 0))
        job.filesTotal = nextFilesTotal
        job.bytesTotal = nextBytesTotal

        applyMonotonicProgress(
            filesUploaded: snapshot.filesUploaded,
            bytesUploaded: snapshot.bytesUploaded,
            to: job
        )

        if nextFilesTotal > 0 || snapshot.filesUploaded > 0 {
            job.status = .uploading
        }
    }

    /// Counts remote checks that S3 refused, so a misconfigured IAM policy shows up as a warning.
    actor RemoteAuditTracker {
        private(set) var inaccessibleCount = 0

        func recordInaccessible() {
            inaccessibleCount += 1
        }

        func warning() -> String? {
            guard inaccessibleCount > 0 else {
                return nil
            }
            return "S3 refused to confirm \(inaccessibleCount.formatted(.number.grouping(.automatic))) backed-up file(s) still exist. Check that the IAM policy allows s3:GetObject and s3:ListBucket (see the README)."
        }
    }

    /// Fails the backup when the bucket keeps no old versions, unless the user opted out.
    /// Returns a warning when versioning could not be checked or was allowed to be off.
    private func checkBucketVersioning(
        bucket: String,
        settings: AppState.Settings,
        glacierClient: GlacierClient
    ) async throws -> String? {
        let state: BucketVersioningState
        do {
            state = try await glacierClient.bucketVersioningState(bucket: bucket)
        } catch is CancellationError {
            throw CancellationError()
        } catch {
            if Self.isLikelyAuthenticationFailure(error) {
                throw error
            }
            return "Couldn't check whether versioning is on for bucket \(bucket) (\(error.localizedDescription)). Add s3:GetBucketVersioning to the IAM policy."
        }

        guard state != .enabled else {
            return nil
        }
        if settings.allowUnversionedBucket {
            return "Versioning is off for bucket \(bucket): changed files overwrite their only backup copy."
        }
        throw BackupEngineError.bucketVersioningNotEnabled(bucket: bucket, state: state)
    }

    private func validate(settings: AppState.Settings, sourceRoot: String, bucket: String) throws {
        let accessKey = settings.awsAccessKey.trimmingCharacters(in: .whitespacesAndNewlines)
        if accessKey.isEmpty {
            throw BackupEngineError.invalidSettings("AWS access key is required.")
        }

        let secretKey = settings.awsSecretKey.trimmingCharacters(in: .whitespacesAndNewlines)
        if secretKey.isEmpty {
            throw BackupEngineError.invalidSettings("AWS secret key is required.")
        }

        let region = settings.awsRegion.trimmingCharacters(in: .whitespacesAndNewlines)
        if region.isEmpty {
            throw BackupEngineError.invalidSettings("AWS region is required.")
        }

        let normalizedBucket = bucket.trimmingCharacters(in: .whitespacesAndNewlines)
        if normalizedBucket.isEmpty {
            throw BackupEngineError.invalidSettings("S3 bucket is required.")
        }

        var isDirectory = ObjCBool(false)
        let exists = fileManager.fileExists(atPath: sourceRoot, isDirectory: &isDirectory)
        if !exists || !isDirectory.boolValue {
            throw BackupEngineError.invalidSettings("Source path must be an existing directory: \(sourceRoot)")
        }
    }

    /// The key a file was uploaded to, or for a file not uploaded yet, the key under its source's bucket prefix.
    private static func objectKey(
        for record: FileRecord,
        database: DatabaseService,
        prefixCache: inout [String: String]
    ) throws -> String {
        if !record.glacierKey.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            return record.glacierKey
        }
        let prefix = try sourcePrefix(for: record.sourcePath, database: database, prefixCache: &prefixCache)
        return SourceKeyPrefix.objectKey(prefix: prefix, relativePath: record.relativePath)
    }

    private static func sourcePrefix(
        for sourcePath: String,
        database: DatabaseService,
        prefixCache: inout [String: String]
    ) throws -> String {
        if let cached = prefixCache[sourcePath] {
            return cached
        }
        guard let stored = try database.sourceKeyPrefix(for: sourcePath) else {
            throw BackupEngineError.missingSourceKeyPrefix(sourcePath)
        }
        prefixCache[sourcePath] = stored
        return stored
    }
}
