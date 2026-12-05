package rec;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job R3 - item popularity in the training period (the baselines) and item statistics.
 *
 *   hadoop jar yelp-mr.jar rec.PopularityJob [-D rec.cutoff=<t*>] <output of UserJob> [<cleaned check-ins>] <output>
 *
 * Mapper (PopMapper): from each D line (one distinct user-item pair) item -> "1,recent,0,0"; from each C line (a
 * user's capped co-occurrence list) item -> "0,0,1,0".
 * Optional second input, check-ins "business \t time" (they have no user): CheckinMapper emits item -> "0,0,0,1" for
 * each check-in in the rec.recent.days before t* (never at or after t*).
 * Combiner = sum (same format). Single reducer, so the rankings are global:
 *   N \t item \t all-time users \t recent users \t users in co-occurrence lists \t recent check-ins
 *                                           (every item some user interacted with before t*)
 *   A \t rank \t item \t all-time users     (top rec.pop.list, ties by item ID)  = all-time popularity baseline
 *   R \t rank \t item \t recent users       (top rec.pop.list, items with recent users > 0) = recent popularity
 *   K \t rank \t item \t recent check-ins   (top rec.pop.list; only with check-ins) = check-in popularity
 *   G \t statistic \t value                 (items, pairs, recent items, Gini coefficient of item popularity)
 */
public class PopularityJob extends Configured implements Tool {

    public static class PopMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text item = new Text(), val = new Text();

        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String[] f = value.toString().split("\t", -1);
            if (f[0].equals("D") && f.length >= 3) {
                item.set(f[1]);
                val.set("1," + f[2].trim() + ",0,0");
                ctx.write(item, val);
            } else if (f[0].equals("C") && f.length >= 3) {
                val.set("0,0,1,0");
                for (String i : RecUtil.list(f[2])) {
                    item.set(i);
                    ctx.write(item, val);
                }
            }
        }
    }

    /** Check-ins "business \t time": counts those in [t* - rec.recent.days, t*). */
    public static class CheckinMapper extends Mapper<LongWritable, Text, Text, Text> {
        private long cutoff, start;
        private boolean millis;
        private final Text item = new Text(), val = new Text("0,0,0,1");

        @Override
        protected void setup(Context ctx) {
            Configuration c = ctx.getConfiguration();
            cutoff = RecUtil.cutoff(c);
            start = cutoff - Long.parseLong(c.get("rec.recent.days", "30")) * RecUtil.DAY;
            millis = RecUtil.millis(c);
        }

        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String[] f = value.toString().split("\t", -1);
            if (f.length < 2 || f[0].isEmpty()) return;
            long ts;
            try {
                ts = Long.parseLong(f[1].trim());
            } catch (NumberFormatException e) {
                ctx.getCounter(RecUtil.GROUP, "bad_checkin_lines").increment(1);
                return;
            }
            if (millis) ts = Math.floorDiv(ts, 1000L);
            if (ts < start || ts >= cutoff) return;
            ctx.getCounter(RecUtil.GROUP, "recent_checkins").increment(1);
            item.set(f[0]);
            ctx.write(item, val);
        }
    }

    public static class SumCombiner extends Reducer<Text, Text, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            long[] s = sum(values);
            ctx.write(key, new Text(s[0] + "," + s[1] + "," + s[2] + "," + s[3]));
        }
    }

    static long[] sum(Iterable<Text> values) {
        long[] s = new long[4];
        for (Text v : values) {
            String[] p = v.toString().split(",");
            for (int i = 0; i < 4; i++) s[i] += Long.parseLong(p[i]);
        }
        return s;
    }

    public static class PopReducer extends Reducer<Text, Text, Text, Text> {
        private final Map<String, long[]> items = new HashMap<>(), checkinOnly = new HashMap<>();
        private final Text tagN = new Text("N");

        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            long[] s = sum(values);
            String item = key.toString();
            if (s[0] == 0 && s[2] == 0) {                  // check-ins only: no user interacted with it before t*
                checkinOnly.put(item, s);
                return;
            }
            items.put(item, s);
            ctx.write(tagN, new Text(item + "\t" + s[0] + "\t" + s[1] + "\t" + s[2] + "\t" + s[3]));
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            int list = Integer.parseInt(ctx.getConfiguration().get("rec.pop.list", "2000"));
            ranking(ctx, "A", 0, list, items);
            ranking(ctx, "R", 1, list, items);
            Map<String, long[]> withCheckins = new HashMap<>(items);    // a business can be busy without reviews
            withCheckins.putAll(checkinOnly);
            ranking(ctx, "K", 3, list, withCheckins);
            List<Long> counts = new ArrayList<>();
            long pairs = 0, recentItems = 0, checkinItems = 0;
            for (long[] s : withCheckins.values()) if (s[3] > 0) checkinItems++;
            for (long[] s : items.values()) {
                if (s[0] > 0) counts.add(s[0]);
                pairs += s[0];
                if (s[1] > 0) recentItems++;
            }
            counts.sort(null);
            double weighted = 0;
            for (int i = 0; i < counts.size(); i++) weighted += (i + 1) * (double) counts.get(i);
            int n = counts.size();
            double gini = n == 0 || pairs == 0 ? 0 : 2 * weighted / (n * (double) pairs) - (n + 1) / (double) n;
            stat(ctx, "train_items", Long.toString(n));
            stat(ctx, "train_user_item_pairs", Long.toString(pairs));
            stat(ctx, "recent_items", Long.toString(recentItems));
            stat(ctx, "gini_item_popularity", String.format(Locale.ROOT, "%.4f", gini));
            if (checkinItems > 0) stat(ctx, "recent_checkin_items", Long.toString(checkinItems));
        }

        private void stat(Context ctx, String k, String v) throws IOException, InterruptedException {
            ctx.write(new Text("G"), new Text(k + "\t" + v));
        }

        private void ranking(Context ctx, String tag, int field, int max, Map<String, long[]> from)
                throws IOException, InterruptedException {
            List<Map.Entry<String, long[]>> e = new ArrayList<>();
            for (Map.Entry<String, long[]> x : from.entrySet()) if (x.getValue()[field] > 0) e.add(x);
            e.sort((a, b) -> {
                int c = Long.compare(b.getValue()[field], a.getValue()[field]);
                return c != 0 ? c : a.getKey().compareTo(b.getKey());
            });
            Text t = new Text(tag);
            for (int r = 0; r < Math.min(max, e.size()); r++) {
                ctx.write(t, new Text((r + 1) + "\t" + e.get(r).getKey() + "\t" + e.get(r).getValue()[field]));
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2 && args.length != 3) {
            System.err.println("usage: rec.PopularityJob [-D rec.cutoff=<t*>] <output of UserJob> [<check-ins>] <output>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "rec-R3-popularity");
        job.setJarByClass(PopularityJob.class);
        job.setCombinerClass(SumCombiner.class);
        job.setReducerClass(PopReducer.class);
        job.setNumReduceTasks(1);                                      // global rankings
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        if (args.length == 3) {
            RecUtil.cutoff(getConf());                                 // the check-in window needs t*
            MultipleInputs.addInputPath(job, new Path(args[0]), TextInputFormat.class, PopMapper.class);
            MultipleInputs.addInputPath(job, new Path(args[1]), TextInputFormat.class, CheckinMapper.class);
        } else {
            job.setMapperClass(PopMapper.class);
            FileInputFormat.addInputPath(job, new Path(args[0]));
        }
        FileOutputFormat.setOutputPath(job, new Path(args[args.length - 1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new PopularityJob(), args));
    }
}
