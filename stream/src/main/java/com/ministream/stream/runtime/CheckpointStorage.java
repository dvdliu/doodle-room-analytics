package com.ministream.stream.runtime;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Keeps completed checkpoints on disk, one directory per checkpoint.
 *
 * <pre>
 * checkpoints/
 *   chk-7/
 *     3-0.state      state of operator 3, subtask 0
 *     3-1.state
 *     ...
 * </pre>
 *
 * A checkpoint is written into chk-7.inprogress and renamed to chk-7 only once every file is
 * there. The rename is atomic, so a crash halfway through leaves an .inprogress directory that is
 * ignored, and the previous checkpoint is still the latest.
 *
 * The directory is locked while a job uses it, so two running jobs cannot write into the same
 * checkpoints. The operating system drops the lock when the process exits, even after kill -9, so
 * a restarted job can take it again.
 */
final class CheckpointStorage implements java.io.Closeable {

    private static final String PREFIX = "chk-";

    private final Path dir;
    private final int retained;
    private final java.nio.channels.FileChannel lockFile;
    private final java.nio.channels.FileLock lock;

    CheckpointStorage(Path dir, int retained) throws IOException {
        this.dir = dir;
        this.retained = retained;
        Files.createDirectories(dir);
        lockFile = java.nio.channels.FileChannel.open(dir.resolve(".lock"),
                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.WRITE);
        java.nio.channels.FileLock taken;
        try {
            taken = lockFile.tryLock();
        } catch (java.nio.channels.OverlappingFileLockException e) {
            taken = null; // held by another job in this same JVM
        }
        if (taken == null) {
            lockFile.close();
            throw new IllegalStateException("checkpoint directory " + dir + " is in use by another running job");
        }
        lock = taken;
    }

    /** Releases the directory for the next job. */
    @Override
    public void close() throws IOException {
        try {
            lock.release();
        } finally {
            lockFile.close();
        }
    }

    void write(long id, Map<String, byte[]> states) throws IOException {
        Path tmp = dir.resolve(PREFIX + id + ".inprogress");
        deleteRecursively(tmp);
        Files.createDirectories(tmp);
        for (Map.Entry<String, byte[]> e : states.entrySet()) {
            Files.write(tmp.resolve(e.getKey() + ".state"), e.getValue() == null ? new byte[0] : e.getValue());
        }
        Files.move(tmp, dir.resolve(PREFIX + id), StandardCopyOption.ATOMIC_MOVE);
        List<Long> ids = completedIds();
        for (int i = 0; i < ids.size() - retained; i++) {
            deleteRecursively(dir.resolve(PREFIX + ids.get(i)));
        }
    }

    /** Ids of completed checkpoints, oldest first. */
    List<Long> completedIds() throws IOException {
        List<Long> ids = new ArrayList<>();
        try (Stream<Path> entries = Files.list(dir)) {
            entries.map(p -> p.getFileName().toString())
                    .filter(n -> n.startsWith(PREFIX) && !n.endsWith(".inprogress"))
                    .forEach(n -> ids.add(Long.parseLong(n.substring(PREFIX.length()))));
        }
        ids.sort(null);
        return ids;
    }

    long latestId() throws IOException {
        List<Long> ids = completedIds();
        return ids.isEmpty() ? 0 : ids.get(ids.size() - 1);
    }

    /** The task states of a completed checkpoint, by task key. Empty files mean a task had no state. */
    Map<String, byte[]> read(long id) throws IOException {
        Map<String, byte[]> states = new HashMap<>();
        try (Stream<Path> files = Files.list(dir.resolve(PREFIX + id))) {
            for (Path f : (Iterable<Path>) files::iterator) {
                String name = f.getFileName().toString();
                byte[] bytes = Files.readAllBytes(f);
                states.put(name.substring(0, name.length() - ".state".length()), bytes.length == 0 ? null : bytes);
            }
        }
        return states;
    }

    private static void deleteRecursively(Path p) throws IOException {
        if (!Files.exists(p)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(p)) {
            for (Path q : (Iterable<Path>) walk.sorted(Comparator.reverseOrder())::iterator) {
                Files.delete(q);
            }
        }
    }
}
