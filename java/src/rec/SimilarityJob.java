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
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job R4 - ItemCF similarities: item co-occurrence counted with the "stripes" pattern, normalized to cosine
 * similarity, and the top-N neighbours of each item kept.
 *
 *   hadoop jar yelp-mr.jar rec.SimilarityJob [-D rec.neighbors=200] <output of UserJob> <output of PopularityJob> <output>
 *
 * Mapper: for each user's co-occurrence list (C line, at most rec.cooc.max items), for every item i in it emits
 *   i -> stripe "j:1,k:1,..." (the other items of the list).
 * Combiner: merges the stripes of an item (adds the counts per neighbour; same format in and out).
 * Reducer (one call per item i): adds all stripes into c(i,j), the number of users whose lists contain both items,
 *   and computes  cosine(i,j) = c(i,j) / sqrt(n(i) * n(j)),  where n(x) is the number of lists containing x. The
 *   n(x) come from the PopularityJob output, read once per reducer in setup() (about 150K numbers).
 *   It keeps the rec.neighbors most similar items (ties by count, then item ID).
 * Output:  S \t item \t j:cos,k:cos,...  (most similar first)
 */
public class SimilarityJob extends Configured implements Tool {

    public static class StripeMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text item = new Text(), stripe = new Text();

        @Override
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String[] f = value.toString().split("\t", -1);
            if (!f[0].equals("C") || f.length < 3) return;
            String[] items = RecUtil.list(f[2]);
            if (items.length < 2) return;                       // one item: no pairs (it still counts in n(i))
            ctx.getCounter(RecUtil.GROUP, "cooc_pairs_emitted").increment((long) items.length * (items.length - 1));
            for (int i = 0; i < items.length; i++) {
                StringBuilder b = new StringBuilder();
                for (int j = 0; j < items.length; j++) {
                    if (i == j) continue;
                    if (b.length() > 0) b.append(',');
                    b.append(items[j]).append(":1");
                }
                item.set(items[i]);
                stripe.set(b.toString());
                ctx.write(item, stripe);
            }
        }
    }

    static Map<String, Long> merge(Iterable<Text> values) {
        Map<String, Long> m = new HashMap<>();
        for (Text v : values) {
            String s = v.toString();
            if (s.isEmpty()) continue;
            for (String p : s.split(",")) {
                int c = p.lastIndexOf(':');
                m.merge(p.substring(0, c), Long.parseLong(p.substring(c + 1)), Long::sum);
            }
        }
        return m;
    }

    public static class StripeCombiner extends Reducer<Text, Text, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            StringBuilder b = new StringBuilder();
            for (Map.Entry<String, Long> e : merge(values).entrySet()) {
                if (b.length() > 0) b.append(',');
                b.append(e.getKey()).append(':').append(e.getValue());
            }
            ctx.write(key, new Text(b.toString()));
        }
    }

    public static class CosineReducer extends Reducer<Text, Text, Text, Text> {
        private final Map<String, Long> lists = new HashMap<>();
        private int neighbors;
        private final Text tagS = new Text("S");

        @Override
        protected void setup(Context ctx) throws IOException {
            neighbors = Integer.parseInt(ctx.getConfiguration().get("rec.neighbors", "200"));
            RecUtil.sideLines(ctx.getConfiguration(), "rec.popularity", l -> {
                String[] f = l.split("\t", -1);
                if (f[0].equals("N") && f.length >= 5 && !f[4].equals("0")) lists.put(f[1], Long.parseLong(f[4]));
            });
            if (lists.isEmpty()) throw new IOException("no item counts (N lines) in the PopularityJob output");
        }

        @Override
        public void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            String i = key.toString();
            Long ni = lists.get(i);
            if (ni == null) {
                ctx.getCounter(RecUtil.GROUP, "items_missing_count").increment(1);
                return;
            }
            Map<String, Long> co = merge(values);
            List<Object[]> sims = new ArrayList<>();
            for (Map.Entry<String, Long> e : co.entrySet()) {
                Long nj = lists.get(e.getKey());
                if (nj == null) continue;
                sims.add(new Object[] {e.getKey(), e.getValue() / Math.sqrt((double) ni * nj), e.getValue()});
            }
            sims.sort((a, b) -> {
                int c = Double.compare((Double) b[1], (Double) a[1]);
                if (c != 0) return c;
                c = Long.compare((Long) b[2], (Long) a[2]);
                return c != 0 ? c : ((String) a[0]).compareTo((String) b[0]);
            });
            StringBuilder b = new StringBuilder();
            for (int k = 0; k < Math.min(neighbors, sims.size()); k++) {
                if (k > 0) b.append(',');
                b.append(sims.get(k)[0]).append(':').append(String.format(Locale.ROOT, "%.6g", (Double) sims.get(k)[1]));
            }
            ctx.getCounter(RecUtil.GROUP, "items_with_neighbors").increment(1);
            ctx.getCounter(RecUtil.GROUP, "item_pairs").increment(co.size());
            ctx.write(tagS, new Text(i + "\t" + b));
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("usage: rec.SimilarityJob <output of UserJob> <output of PopularityJob> <output>");
            return 2;
        }
        getConf().set("rec.popularity", args[1]);
        Job job = Job.getInstance(getConf(), "rec-R4-similarity");
        job.setJarByClass(SimilarityJob.class);
        job.setMapperClass(StripeMapper.class);
        job.setCombinerClass(StripeCombiner.class);
        job.setReducerClass(CosineReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[2]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new SimilarityJob(), args));
    }
}
