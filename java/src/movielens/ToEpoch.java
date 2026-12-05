package movielens;

import java.io.IOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * MovieLens 32M only. Author: Yujing Jia (owner of the MovieLens dataset).
 * Last step of the MovieLens data cleaning: the cleaned ratings keep the time as a UTC date, the team code needs
 * integer epoch seconds. Run by scripts/04_prepare_movielens.sh; compiled into rec-mr.jar as movielens.ToEpoch.
 *
 * Map-only job: cleaned MovieLens lines with a UTC date/time -> user \t item \t epoch seconds.
 * Columns (0-based) are set with -D user.col=0 -D item.col=1 -D time.col=2; extra columns are dropped.
 * The header line and lines whose time cannot be read are skipped and counted (counter group "convert").
 * Time formats read as UTC: 2015-03-04 12:34:56, 2015-03-04T12:34:56Z, 2015-03-04 12:34, 2015-03-04,
 * 2015/03/04 ..., or an integer epoch (kept as is).
 *
 * Usage: hadoop jar rec-mr.jar movielens.ToEpoch -D time.col=2 <input folder> <output folder>
 *    or: bash scripts/04_prepare_movielens.sh
 */
public class ToEpoch extends Configured implements Tool {

    private static final DateTimeFormatter DT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /** Returns epoch seconds (UTC), or null if the text is not a time. */
    static Long toEpoch(String s) {
        s = s.trim().replace("\"", "");
        if (s.isEmpty()) return null;
        if (s.chars().allMatch(Character::isDigit)) return Long.parseLong(s);
        s = s.replace("Z", "").replace("+00:00", "").replace(" UTC", "").replace('T', ' ').replace('/', '-').trim();
        int dot = s.indexOf('.');
        if (dot > 0) s = s.substring(0, dot);              // drop fractional seconds
        try {
            if (s.length() == 10) return LocalDate.parse(s).atStartOfDay(ZoneOffset.UTC).toEpochSecond();
            if (s.length() == 16) s = s + ":00";
            return LocalDateTime.parse(s, DT).toEpochSecond(ZoneOffset.UTC);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    public static class EpochMapper extends Mapper<LongWritable, Text, Text, NullWritable> {
        private int userCol, itemCol, timeCol, maxCol;
        private final Text out = new Text();

        @Override
        protected void setup(Context ctx) {
            Configuration c = ctx.getConfiguration();
            userCol = c.getInt("user.col", 0);
            itemCol = c.getInt("item.col", 1);
            timeCol = c.getInt("time.col", 2);
            maxCol = Math.max(userCol, Math.max(itemCol, timeCol));
        }

        @Override
        protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            String[] f = line.indexOf('\t') >= 0 ? line.split("\t", -1) : line.split(",", -1);
            Long t = f.length > maxCol ? toEpoch(f[timeCol]) : null;
            String u = f.length > maxCol ? f[userCol].trim() : "";
            String i = f.length > maxCol ? f[itemCol].trim() : "";
            if (t == null || u.isEmpty() || i.isEmpty()) {
                ctx.getCounter("convert", "lines_skipped").increment(1);   // header or unreadable line
                return;
            }
            out.set(u + "\t" + i + "\t" + t);
            ctx.write(out, NullWritable.get());                        // NullWritable value: no trailing tab
            ctx.getCounter("convert", "lines_converted").increment(1);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: hadoop jar rec-mr.jar movielens.ToEpoch [-D time.col=2] <input> <output>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "movielens-to-epoch");
        job.setJarByClass(ToEpoch.class);
        job.setMapperClass(EpochMapper.class);
        job.setNumReduceTasks(0);                                      // map-only
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new ToEpoch(), args));
    }
}
