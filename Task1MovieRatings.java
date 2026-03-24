import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.net.URI;
import java.util.HashMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Task1MovieRatings {

    public static class RatingMapper extends Mapper<LongWritable, Text, Text, DoubleWritable> {
        private Text movieId = new Text();
        private DoubleWritable rating = new DoubleWritable();

        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] parts = value.toString().split(","); // Thay "," bằng "::" nếu dữ liệu dùng ::
            if (parts.length >= 3) {
                movieId.set(parts[1].trim()); // MovieID
                rating.set(Double.parseDouble(parts[2].trim())); // Rating
                context.write(movieId, rating);
            }
        }
    }

    public static class RatingReducer extends Reducer<Text, DoubleWritable, Text, Text> {
        private HashMap<String, String> movieMap = new HashMap<>();
        private String maxMovie = "";
        private double maxRating = 0.0;

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            URI[] cacheFiles = context.getCacheFiles();
            if (cacheFiles != null && cacheFiles.length > 0) {
                BufferedReader reader = new BufferedReader(new FileReader("movies.txt"));
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split(","); // Thay "," bằng "::" nếu cần
                    if (parts.length >= 2) {
                        movieMap.put(parts[0].trim(), parts[1].trim()); // MovieID -> Title
                    }
                }
                reader.close();
            }
        }

        public void reduce(Text key, Iterable<DoubleWritable> values, Context context) throws IOException, InterruptedException {
            double sum = 0;
            int count = 0;
            for (DoubleWritable val : values) {
                sum += val.get();
                count++;
            }
            double average = sum / count;

            String title = movieMap.get(key.toString());
            if (title == null) {
                title = "Unknown Movie";
            }

            // Tìm phim điểm cao nhất (>= 5 lượt đánh giá)
            if (count >= 5 && average > maxRating) {
                maxRating = average;
                maxMovie = title;
            }

            // Output format: MovieTitle AverageRating: xx (TotalRatings: xx)
            String outValue = String.format("AverageRating: %.2f (TotalRatings: %d)", average, count);
            context.write(new Text(title), new Text(outValue));
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            if (!maxMovie.isEmpty()) {
                String highestMsg = String.format("%s is the highest rated movie with an average rating of %.2f among movies with at least 5 ratings.", maxMovie, maxRating);
                context.write(new Text(highestMsg), new Text(""));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Task 1: Movie Ratings");
        job.setJarByClass(Task1MovieRatings.class);

        job.setMapperClass(RatingMapper.class);
        job.setReducerClass(RatingReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(DoubleWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Đưa file movies.txt vào DistributedCache
        job.addCacheFile(new URI("/user/hadoop/movie/movies.txt#movies.txt"));

        // Thêm thư mục chứa file ratings (tự động đọc cả ratings_1 và ratings_2)
        FileInputFormat.addInputPath(job, new Path("/user/hadoop/rating/"));
        FileOutputFormat.setOutputPath(job, new Path(args[0])); // Truyền đường dẫn output khi chạy

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
