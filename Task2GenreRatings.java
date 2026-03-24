import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.net.URI;
import java.util.HashMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Task2GenreRatings {

    public static class GenreMapper extends Mapper<LongWritable, Text, Text, DoubleWritable> {
        private HashMap<String, String> movieGenresMap = new HashMap<>();

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            URI[] cacheFiles = context.getCacheFiles();
            if (cacheFiles != null && cacheFiles.length > 0) {
                BufferedReader reader = new BufferedReader(new FileReader("movies.txt"));
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.trim().split(","); // Thay "," bằng "::" nếu cần
                    if (parts.length >= 3) {
                        movieGenresMap.put(parts[0].trim(), parts[2].trim()); // MovieID -> Genres
                    }
                }
                reader.close();
            }
        }

        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] parts = value.toString().trim().split(",");
            if (parts.length >= 3) {
                String movieId = parts[1].trim();
                double rating = Double.parseDouble(parts[2].trim());
                
                String genresStr = movieGenresMap.get(movieId);
                if (genresStr != null) {
                    String[] genres = genresStr.split("\\|");
                    for (String genre : genres) {
                        context.write(new Text(genre.trim()), new DoubleWritable(rating));
                    }
                }
            }
        }
    }

    public static class GenreReducer extends Reducer<Text, DoubleWritable, Text, Text> {
        public void reduce(Text key, Iterable<DoubleWritable> values, Context context) throws IOException, InterruptedException {
            double sum = 0;
            int count = 0;
            for (DoubleWritable val : values) {
                sum += val.get();
                count++;
            }
            double average = sum / count;
            
            // Output Format: Genre: AverageRating (TotalRatings)
            String outKey = key.toString() + ":";
            String outValue = String.format("%.2f (%d)", average, count);
            context.write(new Text(outKey), new Text(outValue));
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Task 2: Genre Ratings");
        job.setJarByClass(Task2GenreRatings.class);

        job.setMapperClass(GenreMapper.class);
        job.setReducerClass(GenreReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(DoubleWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.addCacheFile(new URI("/user/hadoop/movie/movies.txt#movies.txt"));

        FileInputFormat.addInputPath(job, new Path("/user/hadoop/rating/"));
        FileOutputFormat.setOutputPath(job, new Path(args[0]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
