// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Garnet.common;
using Garnet.server.BfTreeInterop;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Migration support for RangeIndex keys: source-side snapshot and factory methods.
    /// </summary>
    public sealed partial class RangeIndexManager
    {
        /// <summary>
        /// Discover which of the given keys are RangeIndex keys by reading each via
        /// <see cref="RespCommand.RIGET"/> through the main store string context.
        /// Returns OK + stub bytes for RI keys, WRONGTYPE for non-RI keys.
        /// Mirrors <see cref="VectorManager.GetNamespacesForKeys"/> pattern.
        /// </summary>
        internal unsafe Dictionary<byte[], byte[]> GetRangeIndexKeysForMigration(StoreWrapper storeWrapper, IEnumerable<byte[]> keys)
        {
            var rangeIndexKeys = new Dictionary<byte[], byte[]>(ByteArrayComparer.Instance);

            using var storageSession = new StorageSession(storeWrapper, new(), new(), null, null,
                storeWrapper.DefaultDatabase.Id, readSessionState: null, storeWrapper.DefaultDatabase.VectorManager, logger);

            Span<byte> stubSpan = stackalloc byte[IndexSizeBytes];

            foreach (var key in keys)
            {
                fixed (byte* keyPtr = key)
                {
                    var keyPsb = PinnedSpanByte.FromPinnedPointer(keyPtr, key.Length);

                    StringInput input = default;
                    input.header.cmd = RespCommand.RIGET;

                    var output = StringOutput.FromPinnedSpan(stubSpan);
                    var status = storageSession.Read_MainStore(keyPsb.ReadOnlySpan, ref input, ref output, ref storageSession.stringBasicContext);

                    if (status != GarnetStatus.OK)
                        continue;

                    var outputSpan = output.SpanByteAndMemory.IsSpanByte
                        ? output.SpanByteAndMemory.SpanByte.ReadOnlySpan
                        : output.SpanByteAndMemory.MemoryReadOnlySpan;

                    rangeIndexKeys[key] = outputSpan.ToArray();

                    if (!output.SpanByteAndMemory.IsSpanByte)
                        output.SpanByteAndMemory.Dispose();
                }
            }

            return rangeIndexKeys;
        }
        /// <summary>
        /// Default chunk size for streaming BfTree snapshot data during migration.
        /// </summary>
        internal const int DefaultMigrationChunkSize = 256 * 1024;

        /// <summary>
        /// Source side: create a migration reader that snapshots the BfTree under an exclusive lock
        /// and produces chunked migration records via async file reads.
        /// </summary>
        /// <param name="localServerSession">The local server session for store access.</param>
        /// <param name="keyBytes">The key bytes of the RangeIndex to serialize.</param>
        /// <param name="stubBytes">The stub bytes for the RangeIndex.</param>
        /// <param name="chunkSize">The chunk size for streaming. Defaults to <see cref="DefaultMigrationChunkSize"/>.</param>
        internal RangeIndexMigrationReader SnapshotRangeIndexAndCreateReader(LocalServerSession localServerSession, ReadOnlySpan<byte> keyBytes, ReadOnlySpan<byte> stubBytes, int chunkSize = DefaultMigrationChunkSize)
        {
            if (!SnapshotForMigration(localServerSession.storageSession, keyBytes, out var snapshotPath, out var totalBytes))
                throw new InvalidOperationException("Failed to snapshot BfTree for migration");

            var serializer = new RangeIndexChunkedSerializer(keyBytes.ToArray(), stubBytes.ToArray(), totalBytes);
            var fileStream = new FileStream(snapshotPath, FileMode.Open, FileAccess.Read, FileShare.Read, bufferSize: chunkSize);
            return new RangeIndexMigrationReader(serializer, fileStream, chunkSize);
        }

        /// <summary>
        /// Derive a temporary file path for an in-progress inbound migration.
        /// Format: {dataDir}/rangeindex/.migration-tmp/{guid}.bftree
        /// </summary>
        internal string DeriveTempMigrationPath()
        {
            var tmpDir = Path.Combine(dataDir ?? string.Empty, "rangeindex", ".migration-tmp");
            Directory.CreateDirectory(tmpDir);
            return Path.Combine(tmpDir, $"{Guid.NewGuid():N}.bftree");
        }

        /// <summary>
        /// Publish a migrated RangeIndex key: move the temp file to the working path,
        /// recover the native BfTree, and insert the stub into the store via RICREATE RMW.
        /// </summary>
        internal unsafe bool PublishMigratedIndex(ReadOnlySpan<byte> keyBytes, ReadOnlySpan<byte> stubBytes, string tempPath, ref StringBasicContext ctx)
        {
            try
            {
                var workingPath = DeriveWorkingPath(keyBytes);
                Directory.CreateDirectory(Path.GetDirectoryName(workingPath)!);

                // If a data file already exists (e.g., from a previous migration of the same key
                // that was later deleted), remove it so the new snapshot can take its place.
                if (File.Exists(workingPath))
                    File.Delete(workingPath);

                File.Move(tempPath, workingPath);

                ref readonly var srcStub = ref ReadIndex(stubBytes);

                var bfTree = BfTreeService.RecoverFromSnapshot(
                    workingPath,
                    (StorageBackendType)srcStub.StorageBackend,
                    srcStub.CacheSize,
                    srcStub.MinRecordSize,
                    srcStub.MaxRecordSize,
                    srcStub.MaxKeyLen,
                    srcStub.LeafPageSize);

                Span<byte> newStubBytes = stackalloc byte[IndexSizeBytes];
                stubBytes.CopyTo(newStubBytes);
                ref var newStub = ref Unsafe.As<byte, RangeIndexStub>(
                    ref MemoryMarshal.GetReference(newStubBytes));
                newStub.TreeHandle = bfTree.NativePtr;
                newStub.Flags = 0;
                newStub.SerializationPhase = 0;

                var parseState = new SessionParseState();
                fixed (byte* stubPtr = newStubBytes)
                {
                    var stubSlice = PinnedSpanByte.FromPinnedPointer(stubPtr, IndexSizeBytes);
                    parseState.InitializeWithArgument(stubSlice);

                    var input = new StringInput(RespCommand.RICREATE, ref parseState);
                    var output = new StringOutput();
                    var pinnedKey = PinnedSpanByte.FromPinnedSpan(keyBytes);
                    var status = ctx.RMW((FixedSpanByteKey)pinnedKey, ref input, ref output);
                    if (status.IsPending)
                        StorageSession.CompletePendingForSession(ref status, ref output, ref ctx);

                    if (status.Record.Created || status.Record.InPlaceUpdated || status.Record.CopyUpdated)
                    {
                        var keyHash = ctx.GetKeyHash((FixedSpanByteKey)pinnedKey);
                        RegisterIndex(bfTree, keyHash, keyBytes);
                    }
                    else
                    {
                        bfTree.Dispose();
                    }
                }

                return true;
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "PublishMigratedIndex: failed to recover BfTree");
                return false;
            }
        }

        /// <summary>
        /// Source side: snapshot a BfTree for migration under an exclusive lock.
        /// Acquires the exclusive lock, re-reads the stub from the store to get a fresh
        /// <c>TreeHandle</c>. If the tree is live, snapshots it to a temporary migration
        /// file. If evicted, copies the existing flush/checkpoint snapshot file to a
        /// temporary migration file. The temp file is safe from concurrent overwrites
        /// by <see cref="SnapshotTreeForFlush"/> or the native BfTree.
        /// </summary>
        internal bool SnapshotForMigration(StorageSession session, ReadOnlySpan<byte> keyBytes, out string path, out long totalBytes)
        {
            path = null;
            totalBytes = 0;

            Span<byte> stubSpan = stackalloc byte[IndexSizeBytes];
            var keyHash = session.stringBasicContext.GetKeyHash((FixedSpanByteKey)PinnedSpanByte.FromPinnedSpan(keyBytes));
            var migrationPath = DeriveTempMigrationPath();

            rangeIndexLocks.AcquireExclusiveLock(keyHash, out var lockToken);
            try
            {
                // Re-read the stub under exclusive lock to get a fresh TreeHandle
                StringInput input = default;
                input.header.cmd = RespCommand.RIGET;
                var output = StringOutput.FromPinnedSpan(stubSpan);

                var status = session.Read_MainStore(keyBytes, ref input, ref output, ref session.stringBasicContext);
                if (status != GarnetStatus.OK)
                {
                    logger?.LogWarning("SnapshotForMigration: key not found in store");
                    return false;
                }

                ref readonly var stub = ref ReadIndex(stubSpan);

                if (stub.StorageBackend == (byte)StorageBackendType.Memory)
                {
                    logger?.LogWarning("SnapshotForMigration: memory-only trees cannot be migrated");
                    return false;
                }

                if (stub.TreeHandle != nint.Zero && liveIndexes.TryGetValue(stub.TreeHandle, out var treeEntry))
                {
                    // Tree is live — snapshot to a temp migration file (safe from concurrent OnFlush overwrites)
                    treeEntry.Tree.SnapshotToFile(migrationPath);
                }
                else
                {
                    // Tree was evicted — copy the existing flush/checkpoint file to a temp migration file.
                    // Tsavorite guarantees OnFlush runs before OnEvict, so a snapshot file must exist.
                    var existingPath = stub.IsRecovered && recoveredCheckpointToken != Guid.Empty
                        ? DeriveCheckpointPath(keyBytes, recoveredCheckpointToken)
                        : DeriveFlushPath(keyBytes);

                    if (!File.Exists(existingPath))
                    {
                        logger?.LogWarning("SnapshotForMigration: expected snapshot file not found: {Path}", existingPath);
                        return false;
                    }

                    File.Copy(existingPath, migrationPath, overwrite: true);
                }
            }
            finally
            {
                rangeIndexLocks.ReleaseExclusiveLock(lockToken);
            }

            path = migrationPath;
            totalBytes = new FileInfo(migrationPath).Length;
            logger?.LogInformation("SnapshotForMigration: snapshot file {Path}, size {Size} bytes", migrationPath, totalBytes);
            return true;
        }
    }
}