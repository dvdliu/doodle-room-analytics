package com.ministream.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;

/**
 * A sparse index from offsets to byte positions in one segment's log file.
 *
 * Only some records get an entry, about one every few KB. To find an offset, binary search for
 * the last entry at or before it and scan forward from that position. That keeps the index
 * small enough to hold in memory while bounding each scan to a few KB.
 *
 * Each entry is 8 bytes on disk, a 4 byte offset relative to the segment's base offset and a
 * 4 byte file position. The in-memory arrays are the source of truth while running. The file
 * lets a clean restart skip rescanning old segments.
 */
final class OffsetIndex implements Closeable {

    static final int ENTRY_SIZE = 8;

    private final Path path;
    private final long baseOffset;
    private final FileChannel channel;
    private int[] relativeOffsets = new int[64];
    private int[] positions = new int[64];
    private int entries;

    private OffsetIndex(Path path, long baseOffset, FileChannel channel) {
        this.path = path;
        this.baseOffset = baseOffset;
        this.channel = channel;
    }

    /** Opens the index file, creating it if needed, and loads any whole entries in it. */
    static OffsetIndex open(Path path, long baseOffset) throws IOException {
        FileChannel channel = FileChannel.open(path,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        OffsetIndex index = new OffsetIndex(path, baseOffset, channel);
        long size = channel.size();
        int count = (int) (size / ENTRY_SIZE);
        ByteBuffer buf = ByteBuffer.allocate(count * ENTRY_SIZE);
        while (buf.hasRemaining() && channel.read(buf, buf.position()) >= 0) {
            // keep reading until the buffer is full
        }
        buf.flip();
        for (int i = 0; i < count; i++) {
            index.addInMemory(buf.getInt(), buf.getInt());
        }
        if (size % ENTRY_SIZE != 0) {
            // A torn final entry. Drop it so later appends line up on entry boundaries.
            channel.truncate((long) count * ENTRY_SIZE);
        }
        return index;
    }

    synchronized void append(long offset, int position) throws IOException {
        int relative = Math.toIntExact(offset - baseOffset);
        if (entries > 0 && (relative <= relativeOffsets[entries - 1] || position <= positions[entries - 1])) {
            throw new IllegalArgumentException("index entries must increase, got offset " + offset);
        }
        ByteBuffer buf = ByteBuffer.allocate(ENTRY_SIZE).putInt(relative).putInt(position).flip();
        long at = (long) entries * ENTRY_SIZE;
        while (buf.hasRemaining()) {
            at += channel.write(buf, at);
        }
        addInMemory(relative, position);
    }

    /** Position of the last indexed record at or before the target offset, or 0 if there is none. */
    synchronized int lookup(long targetOffset) {
        long relative = targetOffset - baseOffset;
        int lo = 0;
        int hi = entries - 1;
        int found = -1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            if (relativeOffsets[mid] <= relative) {
                found = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return found < 0 ? 0 : positions[found];
    }

    /**
     * True if every entry increases and points inside a log of the given size. A crash can
     * leave an entry pointing past the end of the log, and this catches that case.
     */
    synchronized boolean isConsistentWith(int logSize) {
        for (int i = 0; i < entries; i++) {
            if (positions[i] >= logSize || relativeOffsets[i] < 0) {
                return false;
            }
            if (i > 0 && (relativeOffsets[i] <= relativeOffsets[i - 1] || positions[i] <= positions[i - 1])) {
                return false;
            }
        }
        return true;
    }

    /** Position of the last entry, or 0 if the index is empty. */
    synchronized int lastPosition() {
        return entries == 0 ? 0 : positions[entries - 1];
    }

    synchronized int entryCount() {
        return entries;
    }

    synchronized void clear() throws IOException {
        entries = 0;
        channel.truncate(0);
    }

    void flush() throws IOException {
        channel.force(false);
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }

    void delete() throws IOException {
        close();
        Files.deleteIfExists(path);
    }

    private void addInMemory(int relative, int position) {
        if (entries == relativeOffsets.length) {
            relativeOffsets = Arrays.copyOf(relativeOffsets, entries * 2);
            positions = Arrays.copyOf(positions, entries * 2);
        }
        relativeOffsets[entries] = relative;
        positions[entries] = position;
        entries++;
    }
}
