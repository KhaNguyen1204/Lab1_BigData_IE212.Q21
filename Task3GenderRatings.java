import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.net.URI;
import java.util.HashMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Task3GenderRatings {

    public static class GenderMapper extends Mapper<LongWritable, Text, Text, Text> {
        private HashMap<String, String> userGenderMap = new HashMap<>();

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            URI[] cacheFiles = context.getCacheFiles();
            if (cacheFiles != null) {
                for (URI uri : cacheFiles) {
                    if (uri.toString().contains("users.txt")) {
                        BufferedReader reader = new BufferedReader(new FileReader("users.txt"));
                        String line;
                        while ((line = reader.readLine()) != null) {
                            String[] parts = line.trim().split(","); // Thay "," bằng "::"
                            if (parts.length >= 2) {
                                userGenderMap.put(parts[0].trim(), parts[1].trim()); // UserID -> Gender
                            }
                        }
                        reader.close();
                    }
                }
            }
        }

        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] parts = value.toString().trim().split(",");
            if (parts.length >= 3) {
                String userId = parts[0].trim();
                String movieId = parts[1].trim();
                String rating = parts[2].trim();
                
                String gender = userGenderMap.containsKey(userId) ? userGenderMap.get(userId) : "U"; // U for Unknown
                // Truyền chuỗi chứa cả giới tính và rating (VD: "M_4.5")
                context.write(new Text(movieId), new Text(gender + "_" + rating));
            }
        }
    }

    public static class GenderReducer extends Reducer<Text, Text, Text, Text> {
        private HashMap<String, String> movieMap = new HashMap<>();

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            URI[] cacheFiles = context.getCacheFiles();
            if (cacheFiles != null) {
                for (URI uri : cacheFiles) {
                    if (uri.toString().contains("movies.txt")) {
                        BufferedReader reader = new BufferedReader(new FileReader("movies.txt"));
                        String line;
                        while ((line = reader.readLine()) != null) {
                            String[] parts = line.trim().split(",");
                            if (parts.length >= 2) {
                                movieMap.put(parts[0].trim(), parts[1].trim()); // MovieID -> Title
                            }
                        }
                        reader.close();
                    }
                }
            }
        }

        public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            double sumM = 0, sumF = 0;
            int countM = 0, countF = 0;

            for (Text val : values) {
                String[] parts = val.toString().trim().split("_");
                if (parts.length == 2) {
                    String gender = parts[0].trim();
                    double rating = Double.parseDouble(parts[1].trim());
                    
                    if (gender.equalsIgnoreCase("M")) {
                        sumM += rating;
                        countM++;
                    } else if (gender.equalsIgnoreCase("F")) {
                        sumF += rating;
                        countF++;
                    }
                }
            }

            String avgM = countM > 0 ? String.format("%.2f", sumM / countM) : "N/A";
            String avgF = countF > 0 ? String.format("%.2f", sumF / countF) : "N/A";

            String keyStr = key.toString().trim();
            String title = movieMap.containsKey(keyStr) ? movieMap.get(keyStr) : "Unknown Movie";
            String outKey = title + ":";
            String outValue = String.format("%s, %s", avgM, avgF);
            
            context.write(new Text(outKey), new Text(outValue));
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Task 3: Gender Ratings");
        job.setJarByClass(Task3GenderRatings.class);

        job.setMapperClass(GenderMapper.class);
        job.setReducerClass(GenderReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Cache cả 2 file
        job.addCacheFile(new URI("/user/hadoop/user/users.txt#users.txt"));
        job.addCacheFile(new URI("/user/hadoop/movie/movies.txt#movies.txt"));

        FileInputFormat.addInputPath(job, new Path("/user/hadoop/rating/"));
        FileOutputFormat.setOutputPath(job, new Path(args[0]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
