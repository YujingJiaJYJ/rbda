package rec;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.compress.CompressionCodec;
import org.apache.hadoop.io.compress.CompressionCodecFactory;

/**
 * Settings and helpers shared by the recommendation and evaluation jobs (package rec).
 *
 * The jobs work on any dataset cleaned into the team's common format, one positive interaction per line:
 *     user_id \t item_id \t timestamp
 * so the same code evaluates Yelp, Amazon, KuaiRand, and MovieLens. Settings (passed with -D):
 *   rec.time.unit      s (default) or ms: unit of the timestamps
 *   rec.split.quantile 0.9: share of interactions before the cutoff t*
 *   rec.cutoff         t* in seconds (set by the script from the output of CutoffJob)
 *   rec.min.train      10: minimum distinct training items of an eligible user
 *   rec.hs             1,3,5,10: history lengths h
 *   rec.k              20: length of each recommendation list
 *   rec.recent.days    30: window of recent popularity (7 for KuaiRand)
 *   rec.cooc.max       100: most recent training items per user used to count co-occurrences
 *   rec.neighbors      200: neighbours kept per item (top-N)
 *   rec.pop.list       2000: length of the stored popularity rankings
 *   rec.boot           1000: bootstrap resamples;  rec.seed 42: their random seed
 * Every output line starts with a tag (H, C, D, N, A, R, G, S, Q, M, ...) so one folder can feed several jobs.
 */
public final class RecUtil {
    public static final String GROUP = "rec";
    public static final long DAY = 86400L;

    private RecUtil() {
    }

    /** "user \t item \t timestamp" -> {user, item, seconds}, or null if the line is not in that format. */
    public static String[] interaction(String line, boolean millis) {
        String[] f = line.split("\t", -1);
        if (f.length < 3 || f[0].isEmpty() || f[1].isEmpty() || bad(f[0]) || bad(f[1])) return null;
        try {
            long ts = Long.parseLong(f[2].trim());
            return new String[] {f[0], f[1], Long.toString(millis ? Math.floorDiv(ts, 1000L) : ts)};
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** IDs must not contain the separators used in the job outputs. */
    static boolean bad(String id) {
        return id.indexOf(',') >= 0 || id.indexOf(':') >= 0 || id.indexOf(' ') >= 0;
    }

    public static boolean millis(Configuration conf) {
        return "ms".equals(conf.get("rec.time.unit", "s"));
    }

    public static int[] hs(Configuration conf) {
        String[] p = conf.get("rec.hs", "1,3,5,10").split(",");
        int[] h = new int[p.length];
        for (int i = 0; i < p.length; i++) h[i] = Integer.parseInt(p[i].trim());
        return h;
    }

    public static int maxH(Configuration conf) {
        int m = 0;
        for (int h : hs(conf)) m = Math.max(m, h);
        return m;
    }

    public static long cutoff(Configuration conf) {
        String c = conf.get("rec.cutoff");
        if (c == null) throw new IllegalArgumentException("rec.cutoff is not set (run CutoffJob first)");
        return Long.parseLong(c.trim());
    }

    /** Receives the lines of a side file one by one (so a large file never has to be held as a list). */
    public interface LineHandler {
        void line(String l);
    }

    /**
     * Reads small side data in setup(): a single file, or every data file of a job's output folder (files whose names
     * start with "_" or "." are skipped). Compressed files (.deflate, .gz, .bz2, ...) are decompressed by the codec
     * Hadoop associates with their extension. Returns the number of lines; fails if there are none, so a wrong path
     * stops the job instead of silently producing empty results.
     */
    public static long sideLines(Configuration conf, String key, LineHandler handler) throws IOException {
        String dir = conf.get(key);
        if (dir == null) throw new IllegalArgumentException(key + " is not set");
        Path p = new Path(dir);
        FileSystem fs = p.getFileSystem(conf);
        CompressionCodecFactory codecs = new CompressionCodecFactory(conf);
        List<Path> files = new ArrayList<>();
        for (FileStatus st : fs.listStatus(p)) {                       // a plain file lists as itself
            String name = st.getPath().getName();
            if (!name.startsWith("_") && !name.startsWith(".") && !st.isDirectory()) files.add(st.getPath());
        }
        long n = 0;
        for (Path f : files) {
            CompressionCodec codec = codecs.getCodec(f);
            InputStream in = codec == null ? fs.open(f) : codec.createInputStream(fs.open(f));
            try (BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String l;
                while ((l = r.readLine()) != null) {
                    handler.line(l);
                    n++;
                }
            }
        }
        if (n == 0) throw new IOException("no lines read from " + dir + " (" + key + "): wrong path or empty output?");
        return n;
    }

    /** Ideal DCG of a list with min(targets, k) hits at the top. */
    public static double idcg(int targets, int k) {
        double s = 0;
        for (int r = 1; r <= Math.min(targets, k); r++) s += 1.0 / (Math.log(r + 1) / Math.log(2));
        return s;
    }

    public static double gain(int rank) {                    // rank starts at 1
        return 1.0 / (Math.log(rank + 1) / Math.log(2));
    }

    public static String join(List<String> items, int max) {
        StringBuilder b = new StringBuilder();
        for (int i = 0; i < Math.min(max, items.size()); i++) {
            if (i > 0) b.append(',');
            b.append(items.get(i));
        }
        return b.toString();
    }

    public static String[] list(String s) {
        return s.isEmpty() ? new String[0] : s.split(",");
    }
}
