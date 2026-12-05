package rec;

import java.io.IOException;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job R1 - chronological cutoff t*: the time before which rec.split.quantile (0.9) of all interactions happened.
 *
 *   hadoop jar yelp-mr.jar rec.CutoffJob [-D rec.time.unit=s|ms] <cleaned interactions> <output>
 *
 * Mapper: counts interactions per day (in-mapper combining) and emits one histogram "day:count,..." per task.
 * Combiner and reducer: merge the histograms (same format). The single reducer finds the day d in which the
 * cumulative share reaches the quantile and sets t* = the end of that day (midnight UTC after d), so training is
 * everything before t* and the test period starts at t*.
 * Output lines: cutoff_ts, cutoff_date, interactions, train, test, train_share, first_date, last_date.
 */
public class CutoffJob extends Configured implements Tool {
    static final Text KEY = new Text("T");

    static Map<Long, Long> parse(String s, Map<Long, Long> into) {
        if (s.isEmpty()) return into;
        for (String p : s.split(",")) {
            int c = p.indexOf(':');
            into.merge(Long.parseLong(p.substring(0, c)), Long.parseLong(p.substring(c + 1)), Long::sum);
        }
        return into;
    }

    static String format(Map<Long, Long> h) {
        StringBuilder b = new StringBuilder();
        for (Map.Entry<Long, Long> e : h.entrySet()) {
            if (b.length() > 0) b.append(',');
            b.append(e.getKey()).append(':').append(e.getValue());
        }
        return b.toString();
    }

    public static class DayMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Map<Long, Long> days = new HashMap<>();
        private boolean millis;

        @Override
        protected void setup(Context ctx) {
            millis = RecUtil.millis(ctx.getConfiguration());
        }

        @Override
        public void map(LongWritable key, Text value, Context ctx) {
            String[] r = RecUtil.interaction(value.toString(), millis);
            if (r == null) {
                if (!value.toString().trim().isEmpty()) ctx.getCounter(RecUtil.GROUP, "bad_lines").increment(1);
                return;
            }
            days.merge(Math.floorDiv(Long.parseLong(r[2]), RecUtil.DAY), 1L, Long::sum);
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            if (!days.isEmpty()) ctx.write(KEY, new Text(format(days)));
        }
    }

    public static class MergeCombiner extends Reducer<Text, Text, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            Map<Long, Long> h = new TreeMap<>();
            for (Text v : values) parse(v.toString(), h);
            ctx.write(key, new Text(format(h)));
        }
    }

    public static class CutoffReducer extends Reducer<Text, Text, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            TreeMap<Long, Long> h = new TreeMap<>();
            for (Text v : values) parse(v.toString(), h);
            double q = Double.parseDouble(ctx.getConfiguration().get("rec.split.quantile", "0.9"));
            long total = 0;
            for (long n : h.values()) total += n;
            long target = (long) Math.ceil(q * total - 1e-9);   // exact count, safe from rounding (0.9 * 30 = 27)
            long run = 0, day = h.lastKey();
            for (Map.Entry<Long, Long> e : h.entrySet()) {
                run += e.getValue();
                if (run >= target) { day = e.getKey(); break; }
            }
            long train = 0;
            for (Map.Entry<Long, Long> e : h.headMap(day, true).entrySet()) train += e.getValue();
            long cutoff = (day + 1) * RecUtil.DAY;
            write(ctx, "cutoff_ts", Long.toString(cutoff));
            write(ctx, "cutoff_date", LocalDate.ofEpochDay(day + 1).toString());
            write(ctx, "interactions", Long.toString(total));
            write(ctx, "train", Long.toString(train));
            write(ctx, "test", Long.toString(total - train));
            write(ctx, "train_share", String.format(Locale.ROOT, "%.4f", train / (double) total));
            write(ctx, "first_date", LocalDate.ofEpochDay(h.firstKey()).toString());
            write(ctx, "last_date", LocalDate.ofEpochDay(h.lastKey()).toString());
        }

        private void write(Context ctx, String k, String v) throws IOException, InterruptedException {
            ctx.write(new Text(k), new Text(v));
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: rec.CutoffJob [-D rec.time.unit=s|ms] <interactions> <output>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "rec-R1-cutoff");
        job.setJarByClass(CutoffJob.class);
        job.setMapperClass(DayMapper.class);
        job.setCombinerClass(MergeCombiner.class);
        job.setReducerClass(CutoffReducer.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new CutoffJob(), args));
    }
}
