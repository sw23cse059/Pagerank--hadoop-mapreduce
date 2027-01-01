package com.example.pagerank;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * One MapReduce job performs one PageRank iteration.
 * Input line format: node<TAB>comma-separated-outgoing-neighbours
 * Example: A<TAB>B,C
 * Each input node starts with rank 1/N. Dangling-node mass is not redistributed
 * in this teaching implementation.
 */
public class PageRank {
    private static final double DAMPING = 0.85;

    public static class RankMapper extends Mapper<Object, Text, Text, Text> {
        @Override
        protected void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty() || line.startsWith("#")) return;

            String[] parts = line.split("\\t", 2);
            if (parts.length != 2) {
                throw new IOException("Invalid input. Expected node<TAB>rank<TAB>neighbours or node<TAB>neighbours: " + line);
            }

            String node = parts[0].trim();
            String[] fields = parts[1].split("\\t", 2);
            double rank;
            String neighbours;
            if (fields.length == 2) {
                rank = Double.parseDouble(fields[0].trim());
                neighbours = fields[1].trim();
            } else {
                // Initial graph input: node<TAB>neighbour1,neighbour2
                rank = context.getConfiguration().getDouble("pagerank.initialRank", 1.0);
                neighbours = fields[0].trim();
            }

            context.write(new Text(node), new Text("S|" + neighbours));
            if (!neighbours.isEmpty() && !neighbours.equals("-")) {
                String[] links = neighbours.split(",");
                double share = rank / links.length;
                for (String link : links) {
                    String destination = link.trim();
                    if (!destination.isEmpty()) {
                        context.write(new Text(destination), new Text("R|" + share));
                    }
                }
            }
        }
    }

    public static class RankReducer extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text node, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            String structure = "";
            double incoming = 0.0;
            for (Text value : values) {
                String item = value.toString();
                if (item.startsWith("S|")) structure = item.substring(2);
                else if (item.startsWith("R|")) incoming += Double.parseDouble(item.substring(2));
            }
            double rank = (1.0 - DAMPING) + DAMPING * incoming;
            context.write(node, new Text(String.format(java.util.Locale.US, "%.10f\\t%s", rank, structure)));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: PageRank <input> <output> <iterations>");
            System.exit(2);
        }
        int iterations = Integer.parseInt(args[2]);
        if (iterations < 1) throw new IllegalArgumentException("iterations must be >= 1");

        Configuration conf = new Configuration();
        Path input = new Path(args[0]);
        Path output = null;

        for (int i = 0; i < iterations; i++) {
            output = new Path(args[1] + "/iteration-" + (i + 1));
            Job job = Job.getInstance(conf, "PageRank iteration " + (i + 1));
            job.setJarByClass(PageRank.class);
            job.setMapperClass(RankMapper.class);
            job.setReducerClass(RankReducer.class);
            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(Text.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(Text.class);
            FileInputFormat.addInputPath(job, input);
            FileOutputFormat.setOutputPath(job, output);
            if (!job.waitForCompletion(true)) System.exit(1);
            input = output;
        }
        System.out.println("PageRank completed. Final output: " + output);
    }
}
