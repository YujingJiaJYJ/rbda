package rec;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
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
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job R2 - per-user training lists, the input of the popularity and ItemCF jobs (step 4 of the proposal).
 * Selecting eligible users and their histories is step 5 and is done in Trino (trino/select_users.sql).
 *
 *   hadoop jar yelp-mr.jar rec.UserJob -D rec.cutoff=<t*> [-D ...] <cleaned interactions> <output>
 *
 * Mapper: user -> item \t time. Reducer (one call per user, all of that user's interactions):
 *   training = interactions before t*, test = at or after t* (test interactions are only counted: no training
 *   statistic uses them). A user's training items are counted once each (a repeat visit is the same item), ordered
 *   by their latest training time, most recent first.
 * Output (tagged lines):
 *   C \t user \t up to rec.cooc.max most recent training items        (every user with training items)
 *   D \t item \t recent (1 if the user's latest training interaction is within rec.recent.days of t*)
 *                                                                      (one line per distinct user-item pair)
 */
public class UserJob extends Configured implements Tool {

    public static class UserMapper extends Mapper<LongWritable, Text, Text, Text> {
        private boolean millis;
        private final Text user = new Text(), rest = new Text();

        @Override
        protected void setup(Context ctx) {
            millis = RecUtil.millis(ctx.getConfiguration());
        }

        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String[] r = RecUtil.interaction(value.toString(), millis);
            if (r == null) {
                if (!value.toString().trim().isEmpty()) ctx.getCounter(RecUtil.GROUP, "bad_lines").increment(1);
                return;
            }
            user.set(r[0]);
            rest.set(r[1] + "\t" + r[2]);
            ctx.write(user, rest);
        }
    }

    public static class UserReducer extends Reducer<Text, Text, Text, Text> {
        private long cutoff, recentStart;
        private int coocMax;
        private final Text tagC = new Text("C"), tagD = new Text("D");

        @Override
        protected void setup(Context ctx) {
            Configuration c = ctx.getConfiguration();
            cutoff = RecUtil.cutoff(c);
            recentStart = cutoff - Long.parseLong(c.get("rec.recent.days", "30")) * RecUtil.DAY;
            coocMax = Integer.parseInt(c.get("rec.cooc.max", "100"));
        }

        private void count(Context ctx, String name, long n) {
            ctx.getCounter(RecUtil.GROUP, name).increment(n);
        }

        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            Map<String, Long> latest = new HashMap<>();           // training item -> latest training time
            long nTrain = 0, nTest = 0;
            for (Text v : values) {
                String s = v.toString();                         // copy: Hadoop reuses the Text object
                int t = s.indexOf('\t');
                String item = s.substring(0, t);
                long ts = Long.parseLong(s.substring(t + 1));
                if (ts < cutoff) {
                    nTrain++;
                    latest.merge(item, ts, Math::max);
                } else {
                    nTest++;
                }
            }
            String u = key.toString();
            count(ctx, "users", 1);
            count(ctx, "train_interactions", nTrain);
            count(ctx, "test_interactions", nTest);
            if (!latest.isEmpty()) count(ctx, "users_with_train", 1);
            if (nTest > 0) count(ctx, "users_with_test", 1);

            List<String> order = new ArrayList<>(latest.keySet());   // most recent first, ties by item ID
            order.sort((a, b) -> {
                int c = Long.compare(latest.get(b), latest.get(a));
                return c != 0 ? c : a.compareTo(b);
            });
            for (String item : order) {
                ctx.write(tagD, new Text(item + "\t" + (latest.get(item) >= recentStart ? 1 : 0)));
            }
            if (!order.isEmpty()) {             // every user with training items: counts n(i) for the cosine;
                if (order.size() >= 2) count(ctx, "cooc_users", 1);     // only lists of 2+ give pairs
                if (order.size() > coocMax) count(ctx, "cooc_users_truncated", 1);
                ctx.write(tagC, new Text(u + "\t" + RecUtil.join(order, coocMax)));
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: rec.UserJob -D rec.cutoff=<t*> <interactions> <output>");
            return 2;
        }
        RecUtil.cutoff(getConf());                                    // fail early if t* is missing
        Job job = Job.getInstance(getConf(), "rec-R2-training-lists");
        job.setJarByClass(UserJob.class);
        job.setMapperClass(UserMapper.class);
        job.setReducerClass(UserReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new UserJob(), args));
    }
}
