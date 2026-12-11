package pl.umk.mat.faramir.cannon;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Scanner;
import java.net.InetAddress;
import java.net.UnknownHostException;
import org.pcj.PCJ;
import org.pcj.RegisterStorage;
import org.pcj.StartPoint;
import org.pcj.Storage;

@RegisterStorage
public class MainProfile implements StartPoint {

    @Storage
    enum Vars {
        a, b, dummy
    }

    private Matrix a;
    private Matrix b;
    private boolean dummy;

    @Override
    public void main() throws Throwable {
        Locale.setDefault(Locale.ENGLISH);

        int sqrt = (int) Math.sqrt(PCJ.threadCount());
        if (sqrt * sqrt != PCJ.threadCount()) {
            System.err.println("Number ot threads should be perfect square");
            return;
        }
        File fileA = new File(PCJ.getProperty("A"));
        if (!fileA.isFile()) {
            System.err.println("File not found: " + fileA);
            return;
        }
        File fileB = new File(PCJ.getProperty("B"));
        if (!fileB.isFile()) {
            System.err.println("File not found: " + fileB);
            return;
        }

        int n;
        int sizePerThread;
        int myRow = PCJ.myId() / sqrt;
        int myCol = PCJ.myId() % sqrt;
        int k = (myRow + myCol) % sqrt;
        Instant startTime = Instant.now();
        Matrix matrixA;
        try (Scanner scannerA = new Scanner(new BufferedReader(new FileReader(fileA)))) {
            String line = scannerA.nextLine();
            n = line.split("\\s+").length;
            if (n % sqrt != 0) {
                System.err.println("Matrix size should be dividable by " + sqrt);
                return;
            }
            sizePerThread = n / sqrt;
            for (int y = 0; y < sizePerThread * myRow; ++y) {
                line = scannerA.nextLine();
            }
            matrixA = new Matrix(sizePerThread);
            for (int y = 0; y < sizePerThread; ++y) {
                String[] values = line.split("\\s+");
                for (int x = 0; x < sizePerThread; ++x) {
                    matrixA.setValue(y, x, Double.parseDouble(values[sizePerThread * k + x]));
                }

                if (scannerA.hasNextLine()) {
                    line = scannerA.nextLine();
                }
            }
        }

        Matrix matrixB;
        try (Scanner scannerB = new Scanner(new BufferedReader(new FileReader(fileB)))) {
            String line = scannerB.nextLine();
            for (int y = 0; y < sizePerThread * k; ++y) {
                line = scannerB.nextLine();
            }
            matrixB = new Matrix(sizePerThread);
            for (int y = 0; y < sizePerThread; ++y) {
                String[] values = line.split("\\s+");
                for (int x = 0; x < sizePerThread; ++x) {
                    matrixB.setValue(y, x, Double.parseDouble(values[sizePerThread * myCol + x]));
                }

                if (scannerB.hasNextLine()) {
                    line = scannerB.nextLine();
                }
            }
        }
        boolean profile = Boolean.parseBoolean(PCJ.getProperty("profile", "false"));
        long[][] timings = profile ? new long[sqrt][5] : null;
        String host = profile ? hostname() : "";
        PCJ.barrier();
        if (PCJ.myId() == 0) {
            System.err.printf("Loading matrix %dx%d takes %.6f%n",
                    n, n, Duration.between(startTime, Instant.now()).toNanos() / 1e9);
        }
        Instant calcStartTime = Instant.now();
        long calcStartNs = profile ? System.nanoTime() : 0L;

        int left = myRow * sqrt + ((myCol - 1 + sqrt) % sqrt);
        int top = ((myRow - 1 + sqrt) % sqrt) * sqrt + myCol;

        Matrix matrixC = new Matrix(sizePerThread);
        for (int i = 1; i <= sqrt; ++i) {
            Instant iterationStartTime = profile ? null : Instant.now();
            long t0 = profile ? System.nanoTime() : 0L;
            if (i < sqrt) {
                PCJ.asyncPut(matrixA, left, Vars.a);    // to left
                PCJ.asyncPut(matrixB, top, Vars.b);     // to up
            }
            long t1 = profile ? System.nanoTime() : 0L;

            matrixC.addMultiply(matrixA, matrixB);
            long t2 = profile ? System.nanoTime() : 0L;

            if (i < sqrt) {
                PCJ.waitFor(Vars.a);
                PCJ.waitFor(Vars.b);
                matrixA = a;
                matrixB = b;
            }
            long t3 = profile ? System.nanoTime() : 0L;

            if (!profile) {
                System.err.printf("Thread-%d finished iteration %d of %d after %.6f%n",
                        PCJ.myId(), i, sqrt, Duration.between(iterationStartTime, Instant.now()).toNanos() / 1e9);
            }
            PCJ.barrier();
            if (profile) {
                long t4 = System.nanoTime();
                // No logging or additional communication within the measured loop.
                timings[i - 1][0] = i < sqrt ? t1 - t0 : 0L;
                timings[i - 1][1] = t2 - t1;
                timings[i - 1][2] = i < sqrt ? t3 - t2 : 0L;
                timings[i - 1][3] = t4 - t3;
                timings[i - 1][4] = t4 - t0;
            } else if (PCJ.myId() == 0) {
                System.err.printf("Iteration %d of %d takes %.6f%n",
                        i, sqrt, Duration.between(iterationStartTime, Instant.now()).toNanos() / 1e9);
            }
        }

        long calcNs = profile ? System.nanoTime() - calcStartNs : 0L;
        double calcSeconds = profile ? calcNs / 1e9
                : Duration.between(calcStartTime, Instant.now()).toNanos() / 1e9;
        if (profile) {
            // All ranks finish their measurements before any profiling I/O.
            PCJ.barrier();
        }
        if (PCJ.myId() == 0) {
            System.err.printf("Multiplication takes %.6f%n", calcSeconds);
        }
        if (profile) {
            String run = PCJ.getProperty("profile.run", "unknown");
            String label = PCJ.getProperty("profile.label", "unspecified");
            int processors = Runtime.getRuntime().availableProcessors();
            String parallelism = System.getProperty("jdk.virtualThreadScheduler.parallelism", "default");
            String maxPool = System.getProperty("jdk.virtualThreadScheduler.maxPoolSize", "default");
            StringBuilder output = new StringBuilder();
            for (int i = 1; i <= sqrt; ++i) {
                long[] t = timings[i - 1];
                // Preserve the familiar iteration messages, but print them after timing.
                output.append(String.format(Locale.ROOT,
                        "Thread-%d finished iteration %d of %d after %.6f%n",
                        PCJ.myId(), i, sqrt, (t[4] - t[3]) / 1e9));
                if (PCJ.myId() == 0) {
                    output.append(String.format(Locale.ROOT,
                            "Iteration %d of %d takes %.6f%n", i, sqrt, t[4] / 1e9));
                }
                // CSV fields: run,label,n,p,rank,host,iteration,shift,init_ns,compute_ns,
                // receive_wait_ns,barrier_ns,iteration_ns,calc_ns,available_cpus,vt_parallelism,vt_maxpool
                output.append(String.format(Locale.ROOT,
                        "PCJ_PROFILE,%s,%s,%d,%d,%d,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%s,%s%n",
                        run, label, n, PCJ.threadCount(), PCJ.myId(), host, i,
                        i < sqrt ? 1 : 0, t[0], t[1], t[2], t[3], t[4], calcNs,
                        processors, parallelism, maxPool));
            }
            System.err.print(output);
        }

        if (!"".equals(PCJ.getProperty("print", ""))) {
            Instant printStartTime = Instant.now();
            switch (PCJ.getProperty("print")) {
                case "at0" -> {
                            String filename = PCJ.getProperty("C").replace("#", String.valueOf(PCJ.myId()));
                            PCJ.at(0, () -> {
                                    try (BufferedWriter bw = new BufferedWriter(new FileWriter(filename))) {
                                            bw.write(matrixC.toString());
                                }
                            });
                    }
                case "local" -> {
                            String filename = PCJ.getProperty("C").replace("#", String.valueOf(PCJ.myId()));
                        try (BufferedWriter bw = new BufferedWriter(new FileWriter(filename))) {
                            bw.write(matrixC.toString());
                        }
                    }
                case "stdout" -> {
                        int right = myRow * sqrt + ((myCol + 1) % sqrt);
                        int down = ((myRow + 1) % sqrt) * sqrt + myCol;

                        if (PCJ.myId() == 0) {
                            PCJ.put(false, 0, Vars.dummy);
                        }
                        for (int y = 0; y < sizePerThread; ++y) {
                            PCJ.waitFor(Vars.dummy);
                            for (int x = 0; x < sizePerThread; ++x) {
                                System.out.printf("%.1f ", matrixC.getValue(y, x));
                            }
                            if (myCol == sqrt - 1) {
                                System.out.println();
                            }
                            PCJ.put(true, right, Vars.dummy);
                        }
                        if (myCol == 0) {
                            PCJ.waitFor(Vars.dummy);
                            PCJ.put(true, down, Vars.dummy);
                        }
                    }
                default -> {
                    System.err.println("Print should be one of: <at0|local|stdout>!");
                }
            }
            PCJ.barrier();
            if (PCJ.myId() == 0) {
                System.err.printf("Print output takes %.6f%n",
                        Duration.between(printStartTime, Instant.now()).toNanos() / 1e9);
            }
        } else {
            if (PCJ.myId() == 0) {
                System.err.println("Writing output skipped");
            }
        }
        if (PCJ.myId() == 0) {
            System.err.printf("Total execution time: %.6f%n",
                    Duration.between(startTime, Instant.now()).toNanos() / 1e9);
        }

    }

    private static String hostname() {
        String host = null; //System.getenv("HOSTNAME");
        if (host == null || host.isBlank()) {
            try {
                host = InetAddress.getLocalHost().getHostName();
            } catch (UnknownHostException e) {
                host = "unknown";
            }
        }
        return host.replaceAll("[^A-Za-z0-9._-]", "_");
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 4) {
            System.err.println("<nodes.txt> <A.txt> <B.txt> <C#.txt>");
            System.exit(1);
        }
        if (!new File(args[0]).isFile()) {
            System.out.println("File not found: " + args[0] + "!");
            System.exit(1);
        }
        if (!new File(args[1]).isFile()) {
            System.out.println("File not found: " + args[1] + "!");
            System.exit(1);
        }
        if (!new File(args[2]).isFile()) {
            System.out.println("File not found: " + args[2] + "!");
            System.exit(1);
        }
        PCJ.executionBuilder(MainProfile.class)
                .addNodes(new File(args[0]))
                .addProperty("A", args[1])
                .addProperty("B", args[2])
                .addProperty("C", args[3])
                .addProperty("print", System.getProperty("print", ""))
                .addProperty("profile", System.getProperty("profile", "false"))
                .addProperty("profile.run", System.getProperty("profile.run", "run_"+(new java.util.Date().getTime()/1000)))
                .addProperty("profile.label", System.getProperty("profile.label", "unspecified")
                        .replaceAll("[^A-Za-z0-9._-]", "_"))
                .start();
    }
}
