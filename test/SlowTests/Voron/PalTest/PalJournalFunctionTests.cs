using System;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text;
using FastTests;
using Sparrow.Server.Platform;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Voron.PalTest
{
    public class PalJournalTests : RavenTestBase
    {
        public PalJournalTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Pal)]
        public unsafe void rvn_get_error_string_WhenCalled_ShouldCreateFile()
        {
            var errBuffer = new byte[256];

            fixed (byte* p = errBuffer)
            {
                var size = Pal.rvn_get_error_string(
                    0,
                    p,
                    256,
                    out var errno
                );

                var errorString = Encoding.UTF8.GetString(p, size);

                if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
                    Assert.StartsWith("The operation completed successfully.", errorString);
                else if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
                    Assert.StartsWith("Success", errorString);
            }
        }

        [RavenFact(RavenTestCategory.Pal)]
        public void OpenJournal_WhenCalled_ShouldCreateFile()
        {
            var file = Path.Combine(NewDataPath(forceCreateDir: true), $"test_journal.{Guid.NewGuid()}");
            var fileSize = 4096L;
            PalFlags.FailCodes ret;

            ret = Pal.rvn_open_journal_for_writes(file, PalFlags.JournalMode.Safe, fileSize, PalFlags.DurabilityMode.DurabililtySupported, out var handle, out var actualSize, out var errno);
            if (ret != PalFlags.FailCodes.Success)
                PalHelper.ThrowLastError(ret, errno, "");

            Assert.Equal(PalFlags.FailCodes.Success, ret);

            Assert.True(File.Exists(file));
            Assert.False(handle.IsInvalid);

            handle.Dispose();

            var length = new FileInfo(file).Length;
            Assert.True(length >= 4096L);
            Assert.Equal(length, actualSize);
        }

        [RavenFact(RavenTestCategory.Pal)]
        public unsafe void WriteJournal_WhenCalled_ShouldWriteOnFile()
        {
            var file = Path.Combine(NewDataPath(forceCreateDir: true), $"test_journal.{Guid.NewGuid()}");
            var fileSize = 4096L;
            PalFlags.FailCodes ret;

            ret = Pal.rvn_open_journal_for_writes(file, PalFlags.JournalMode.Safe, fileSize, PalFlags.DurabilityMode.DurabililtySupported, out var handle, out var actualSize, out var errno);
            if (ret != PalFlags.FailCodes.Success)
                PalHelper.ThrowLastError(ret, errno, "");

            var buffer = PlatformSpecific.NativeMemory.Allocate4KbAlignedMemory(4096, out var stats);
            for (var i = 0; i < 4096 / sizeof(int); i++)
            {
                *((int*)buffer + i) = i;
            }
            var expected = new byte[4096];
            Marshal.Copy((IntPtr)buffer, expected, 0, 4096);
            try
            {
                using var writeContext = SafeJournalWriteContext.Create();
                Pal.journal_entry entry = new() { Base = buffer, NumberOf4Kbs = 1 };
                ret = Pal.rvn_write_journal(handle, writeContext, &entry, 1, 0, out errno);
                if (ret != PalFlags.FailCodes.Success)
                    PalHelper.ThrowLastError(ret, errno, "");
            }
            finally
            {
                PlatformSpecific.NativeMemory.Free4KbAlignedMemory(buffer, 4096, stats);
            }

            handle.Dispose();

            var bytesFromFile = File.ReadAllBytes(file);

            Assert.Equal(expected, bytesFromFile);
        }

        [RavenFact(RavenTestCategory.Pal)]
        public unsafe void WriteJournal_WhenOffsetNotOnFileBeginning_ShouldWriteOnFile()
        {
            var file = Path.Combine(NewDataPath(forceCreateDir: true), $"test_journal.{Guid.NewGuid()}");
            var fileSize = 3 * 4096L;
            PalFlags.FailCodes ret;

            ret = Pal.rvn_open_journal_for_writes(file, PalFlags.JournalMode.Safe, fileSize, PalFlags.DurabilityMode.DurabililtySupported, out var handle, out var actualSize, out var errno);
            if (ret != PalFlags.FailCodes.Success)
                PalHelper.ThrowLastError(ret, errno, "");

            var buffer = PlatformSpecific.NativeMemory.Allocate4KbAlignedMemory(4096, out var stats);
            for (var i = 0; i < 4096 / sizeof(int); i++)
            {
                *((int*)buffer + i) = i;
            }
            var expected = new byte[fileSize];
            Marshal.Copy((IntPtr)buffer, expected, 4096, 4096);
            try
            {
                using var writeContext = SafeJournalWriteContext.Create();
                Pal.journal_entry entry = new() { Base = buffer, NumberOf4Kbs = 1 };
                ret = Pal.rvn_write_journal(handle, writeContext, &entry, 1, 4096, out errno);
                if (ret != PalFlags.FailCodes.Success)
                    PalHelper.ThrowLastError(ret, errno, "");
            }
            finally
            {
                PlatformSpecific.NativeMemory.Free4KbAlignedMemory(buffer, 4096, stats);
            }

            handle.Dispose();

            var bytesFromFile = File.ReadAllBytes(file);

            Assert.Equal(expected, bytesFromFile);
        }

        [RavenFact(RavenTestCategory.Pal)]
        public unsafe void ReadJournal_WhenDo_ShouldRead()
        {
            var file = Path.Combine(NewDataPath(forceCreateDir: true), $"test_journal.{Guid.NewGuid()}");
            const int fileSize = 3 * 4096;
            const int offset = 4096;
            const int length = 4096;
            PalFlags.FailCodes ret;
            
            ret = Pal.rvn_open_journal_for_writes(file, PalFlags.JournalMode.Safe, fileSize, PalFlags.DurabilityMode.DurabililtySupported, out var handle, out var actualSize, out var errno);
            if (ret != PalFlags.FailCodes.Success)
                PalHelper.ThrowLastError(ret, errno, "");

            var buffer = PlatformSpecific.NativeMemory.Allocate4KbAlignedMemory(4096, out var stats);
            for (var i = 0; i < 4096 / sizeof(int); i++)
            {
                *((int*)buffer + i) = i;
            }
            var expected = new byte[fileSize];
            Marshal.Copy((IntPtr)buffer, expected, offset, length);
            try
            {
                using var writeContext = SafeJournalWriteContext.Create();
                Pal.journal_entry entry = new() { Base = buffer, NumberOf4Kbs = length/4096 };
                ret = Pal.rvn_write_journal(handle, writeContext, &entry, 1, offset, out errno);
                if (ret != PalFlags.FailCodes.Success)
                    PalHelper.ThrowLastError(ret, errno, "");
            }
            finally
            {
                PlatformSpecific.NativeMemory.Free4KbAlignedMemory(buffer, 4096, stats);
            }

            handle.Dispose();

            var actual = new byte[length];
            fixed (byte* pActual = actual)
            {
                ret = Pal.rvn_open_journal_for_reads(file, out var rHandle, out errno);
                if (ret != PalFlags.FailCodes.Success)
                    PalHelper.ThrowLastError(ret, errno, "");
                
                ret = Pal.rvn_read_journal(rHandle, pActual, length, offset, out var readActualSize, out errno);
                if (ret != PalFlags.FailCodes.Success)
                    PalHelper.ThrowLastError(ret, errno, "");

                Assert.Equal(length, readActualSize);
            }

            Assert.Equal(expected, expected);
        }

        [RavenFact(RavenTestCategory.Pal)]
        public unsafe void ReadJournal_WhenPassingTheEnd_ShouldReadUntilTheEndAndReturnEOF()
        {
            var file = Path.Combine(NewDataPath(forceCreateDir: true), $"test_journal.{Guid.NewGuid()}");
            const int fileSize = 4096;
            const int offset = fileSize - 500;
            const int readLength = 1000;
            PalFlags.FailCodes ret;

            ret = Pal.rvn_open_journal_for_writes(file, PalFlags.JournalMode.Safe, fileSize, PalFlags.DurabilityMode.DurabililtySupported, out var handle, out var actualSize, out var errno);
            if (ret != PalFlags.FailCodes.Success)
                PalHelper.ThrowLastError(ret, errno, "");

            var buffer = PlatformSpecific.NativeMemory.Allocate4KbAlignedMemory(4096, out var stats);
            for (var i = 0; i < 4096 / sizeof(int); i++)
            {
                *((int*)buffer + i) = i;
            }
            var expected = new byte[500];
            Marshal.Copy((IntPtr)buffer + offset, expected, 0, 500);
            try
            {
                
                
                using var writeContext = SafeJournalWriteContext.Create();
                Pal.journal_entry entry = new() { Base = buffer, NumberOf4Kbs = fileSize/4096 };
                ret = Pal.rvn_write_journal(handle, writeContext, &entry, 1, 0, out errno);
                if (ret != PalFlags.FailCodes.Success)
                    PalHelper.ThrowLastError(ret, errno, "");
            }
            finally
            {
                PlatformSpecific.NativeMemory.Free4KbAlignedMemory(buffer, 4096, stats);
            }

            handle.Dispose();

            var actual = new byte[readLength];
            fixed (byte* pActual = actual)
            {
                ret = Pal.rvn_open_journal_for_reads(file, out var rHandle, out errno);
                if (ret != PalFlags.FailCodes.Success)
                    PalHelper.ThrowLastError(ret, errno, "");

                ret = Pal.rvn_read_journal(rHandle, pActual, 1000, offset, out var readActualSize, out errno);

                if (ret != PalFlags.FailCodes.FailEndOfFile)
                    PalHelper.ThrowLastError(ret, errno, "");

                Assert.Equal(500, readActualSize);
            }

            Assert.Equal(expected, actual.Take(500));
        }

        [RavenFact(RavenTestCategory.Pal)]
        public void TruncateJournal_WhenCalled_ShouldTruncate()
        {
            var file = Path.Combine(NewDataPath(forceCreateDir: true), $"test_journal.{Guid.NewGuid()}");
            PalFlags.FailCodes ret;
            
            const long initSize = 2 * 4096L;
            ret = Pal.rvn_open_journal_for_writes(file, PalFlags.JournalMode.Safe, initSize, PalFlags.DurabilityMode.DurabililtySupported, out var handle, out var actualSize, out var errno);
            if (ret != PalFlags.FailCodes.Success)
                PalHelper.ThrowLastError(ret, errno, "");

            const long truncateSize = 4096L;
            ret = Pal.rvn_truncate_journal(handle, truncateSize, out errno);
            if (ret != PalFlags.FailCodes.Success)
                PalHelper.ThrowLastError(ret, errno, "");

            var actual = new FileInfo(file).Length;
            Assert.Equal(truncateSize, actual);

            handle.Dispose();
        }

        [RavenMultiplatformFact(RavenTestCategory.Pal, RavenPlatform.Linux)]
        public unsafe void TemporaryFilesAreCreatedAndGrownWithoutSyncingTheirDirectory()
        {
            Assert.SkipWhen(Environment.IsPrivilegedProcess, "a privileged process reads every directory");

            // Syncing a directory opens it for reading, so in a directory the process can write but not read, only a file that skips the sync is created.
            var dir = NewDataPath(forceCreateDir: true);
            File.SetUnixFileMode(dir, UnixFileMode.UserWrite | UnixFileMode.UserExecute);
            try
            {
                var ret = Pal.rvn_init_pager(Path.Combine(dir, "temp.buffers"), 64 * 1024, Pal.OpenFileFlags.Temporary, null,
                    out var pager, out _, out _, out _, out var errno);
                Assert.Equal(PalFlags.FailCodes.Success, ret);
                ret = Pal.rvn_increase_pager_size(pager, 256 * 1024, out var grown, out _, out _, out _, out errno);
                Assert.Equal(PalFlags.FailCodes.Success, ret);
                Pal.rvn_close_pager(grown, out errno);
                Pal.rvn_close_pager(pager, out errno);

                ret = Pal.rvn_open_journal_for_writes(Path.Combine(dir, "memory.journal"), PalFlags.JournalMode.PureMemory, 2 * 4096L,
                    PalFlags.DurabilityMode.DurabililtySupported, out var journal, out _, out errno);
                Assert.Equal(PalFlags.FailCodes.Success, ret);
                Assert.Equal(PalFlags.FailCodes.Success, Pal.rvn_truncate_journal(journal, 4096L, out errno));
                journal.Dispose();

                Assert.NotEqual(PalFlags.FailCodes.Success, Pal.rvn_init_pager(Path.Combine(dir, "durable.voron"), 64 * 1024, Pal.OpenFileFlags.None, null,
                    out _, out _, out _, out _, out errno));
                Assert.NotEqual(PalFlags.FailCodes.Success, Pal.rvn_open_journal_for_writes(Path.Combine(dir, "durable.journal"), PalFlags.JournalMode.Safe, 2 * 4096L,
                    PalFlags.DurabilityMode.DurabililtySupported, out var durable, out _, out errno));
                durable.Dispose();
            }
            finally
            {
                File.SetUnixFileMode(dir, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
            }
        }
    }
}
