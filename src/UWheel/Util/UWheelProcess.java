package UWheel.Util;

import Dehoc.Model.Event;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

/** Buffered binary connection to the official µWheel-backed Rust worker. */
final class UWheelProcess implements AutoCloseable {
    private static final int PROTOCOL_ID = 0x5557484c; // UWHL
    private final Process process;
    private final DataInputStream replies;
    private final DataOutputStream commands;

    UWheelProcess(String executable) {
        Path binary = Paths.get(executable).toAbsolutePath();
        if (!Files.isRegularFile(binary)) {
            throw new IllegalStateException("Build the uWheel worker or set -Ddehoc.uwheelBinary. Missing: " + binary);
        }
        try {
            ProcessBuilder builder = new ProcessBuilder(binary.toString()).redirectError(ProcessBuilder.Redirect.INHERIT);
            builder.environment().remove("DEHOC_DB_PASSWORD");
            process = builder.start();
            replies = new DataInputStream(new BufferedInputStream(process.getInputStream()));
            commands = new DataOutputStream(new BufferedOutputStream(process.getOutputStream(), 64 * 1024));
            try {
                if (replies.readInt() != PROTOCOL_ID) {
                    throw new IOException("Unexpected uWheel protocol header");
                }
            } catch (IOException failure) {
                process.destroyForcibly();
                throw failure;
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot start uWheel worker " + binary, failure);
        }
    }

    void insert(Event event) {
        try {
            commands.writeByte('I');
            commands.writeLong(event.time);
            commands.writeInt(event.value);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot send event to uWheel", failure);
        }
    }

    Result range(long start, long end) {
        try {
            commands.writeByte('Q');
            commands.writeLong(start);
            commands.writeLong(end);
            commands.flush();
            int status = replies.readUnsignedByte();
            if (status > 1) {
                throw new IOException("Unexpected uWheel range response: " + status);
            }
            return new Result(status == 1, replies.readLong(), replies.readLong(), replies.readLong(), replies.readLong());
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot read uWheel range [" + start + ", " + end + ")", failure);
        }
    }

    @Override
    public void close() {
        try {
            try {
                commands.close();
            } finally {
                replies.close();
            }
            if (!process.waitFor(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("uWheel worker did not exit after its input was closed");
            }
            if (process.exitValue() != 0) {
                throw new IllegalStateException("uWheel worker exited with status " + process.exitValue());
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot close uWheel worker", failure);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while closing uWheel worker", failure);
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }

    static final class Result {
        final boolean covered;
        final long count;
        final long sum;
        final long slots;
        final long bytes;

        Result(boolean covered, long count, long sum, long slots, long bytes) {
            this.covered = covered;
            this.count = count;
            this.sum = sum;
            this.slots = slots;
            this.bytes = bytes;
        }
    }
}
