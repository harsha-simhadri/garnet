// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers;
using System.Collections.Generic;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.server;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.cluster
{
    /// <summary>
    /// RangeIndex migration support: source-side transmit driver.
    /// </summary>
    internal sealed partial class MigrateSession : IDisposable
    {
        /// <summary>
        /// Transmit a single RangeIndex key to the destination node.
        /// Uses <see cref="RangeIndexManager.SnapshotRangeIndexAndCreateReader"/> to obtain an async
        /// migration reader that snapshots and streams the BfTree data.
        /// Forces a flush and awaits ACK. Does not delete the source key — the caller
        /// is responsible for deletion in the appropriate sketch status phase.
        /// </summary>
        private async Task<bool> TransmitRangeIndexAsync(MigrateOperation mo, byte[] keyBytes, byte[] stubBytes, int chunkSize = RangeIndexManager.DefaultMigrationChunkSize)
        {
            var rangeIndexManager = clusterProvider.storeWrapper.DefaultDatabase.RangeIndexManager;
            var gcs = mo.Client;

            RangeIndexMigrationReader reader;
            try
            {
                reader = rangeIndexManager.SnapshotRangeIndexAndCreateReader(mo.LocalSession, keyBytes, stubBytes, chunkSize);
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "TransmitRangeIndex: failed to snapshot BfTree for key");
                return false;
            }

            var buffer = ArrayPool<byte>.Shared.Rent(chunkSize);
            try
            {
                using (reader)
                {
                    while (!reader.IsComplete)
                    {
                        var payloadLen = await reader.ReadNextChunkAsync(buffer).ConfigureAwait(false);
                        if (payloadLen == 0)
                        {
                            logger?.LogError("TransmitRangeIndex: reader returned zero-length payload with a {Size}-byte buffer", chunkSize);
                            return false;
                        }

                        if (!await WriteOrSendRecordSpanAsync(gcs, MigrationRecordSpanType.SerializedRangeIndexStream, buffer.AsSpan(0, payloadLen)).ConfigureAwait(false))
                        {
                            logger?.LogError("TransmitRangeIndex: failed to write chunk");
                            return false;
                        }
                    }

                    // Force flush and await ACK
                    if (!await HandleMigrateTaskResponseAsync(gcs.SendAndResetIterationBuffer()).ConfigureAwait(false))
                    {
                        logger?.LogError("TransmitRangeIndex: flush failed");
                        return false;
                    }

                    return true;
                }
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "TransmitRangeIndex: unexpected error during transmission");
                return false;
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }

        /// <summary>
        /// Migrate a batch of RangeIndex keys with sketch protection.
        /// Adds all keys to the sketch, transitions through TRANSMITTING → DELETING → MIGRATED
        /// with epoch barriers, ensuring concurrent operations are properly gated.
        /// </summary>
        private async Task<bool> MigrateRangeIndexKeysAsync(MigrateOperation mo, Dictionary<byte[], byte[]> rangeIndexKeys)
        {
            logger?.LogWarning("Migrating {count} RangeIndex keys", rangeIndexKeys.Count);

            // Add all RI keys to sketch during INITIALIZING (no gating yet)
            mo.sketch.Clear();
            mo.sketch.SetStatus(SketchStatus.INITIALIZING);
            foreach (var (key, _) in rangeIndexKeys)
                mo.sketch.TryHashAndStore(key);

            // Block writes during snapshot + transmit
            mo.sketch.SetStatus(SketchStatus.TRANSMITTING);
            await WaitForConfigPropagationAsync().ConfigureAwait(false);

            try
            {
                foreach (var (key, stubBytes) in rangeIndexKeys)
                {
                    if (!await TransmitRangeIndexAsync(mo, key, stubBytes).ConfigureAwait(false))
                    {
                        logger?.LogError("Failed to migrate RangeIndex key");
                        return false;
                    }
                }

                // Block reads + writes during delete
                mo.sketch.SetStatus(SketchStatus.DELETING);
                await WaitForConfigPropagationAsync().ConfigureAwait(false);

                foreach (var (key, _) in rangeIndexKeys)
                {
                    var pinnedKey = PinnedSpanByte.FromPinnedSpan(key);
                    mo.DeleteRangeIndex(pinnedKey);
                }

                return true;
            }
            finally
            {
                // Always clean up the sketch, even on failure, to unblock client operations
                mo.sketch.Clear();
            }
        }
    }
}