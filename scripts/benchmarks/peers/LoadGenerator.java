import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Sends the records every client reads, so no client under test produces its own load. It uses the
 * Kafka Java producer and takes one command per line on a TCP port:
 *
 * <pre>
 *   LOAD topic partitions sizes WINDOW records   keep that many unhandled records in each partition
 *   LOAD topic partitions sizes RATE records     send that many records per second in total
 *   P offset...                                  the next offset to handle, for every partition
 *   MEASURE                                      start to sample the lag every 100 ms
 *   STATS                                        answer with the offsets and the lag so far
 *   STOP                                         stop, wait for every send, answer like STATS
 * </pre>
 *
 * `sizes` is a comma-separated list of value sizes in bytes, used in turn. P and MEASURE have no
 * answer. A load stops when the connection that started it closes.
 */
public class LoadGenerator {
  private static final int LARGE_VALUE = 50_000;
  private static final int VALUES_PER_SIZE = 64;

  public static void main(String[] args) throws IOException {
    if (args.length != 2) {
      System.err.println("usage: LoadGenerator <bootstrap servers> <port>");
      System.exit(2);
    }
    try (ServerSocket server = new ServerSocket(Integer.parseInt(args[1]))) {
      System.out.println("listening on " + server.getLocalPort());
      while (true) {
        Socket socket = server.accept();
        new Thread(() -> serve(socket, args[0])).start();
      }
    }
  }

  private static void serve(Socket socket, String bootstrap) {
    Load load = null;
    try (socket;
        BufferedReader in = new BufferedReader(
            new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        PrintWriter out = new PrintWriter(
            new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8), true)) {
      String line;
      while ((line = in.readLine()) != null) {
        String[] words = line.split(" ");
        if (words[0].equals("LOAD") && load == null) {
          load = new Load(bootstrap, words);
          load.start();
          out.println("{}");
        } else if (load == null) {
          out.println("{\"error\":\"send one LOAD first\"}");
        } else if (words[0].equals("P")) {
          load.progress(words);
        } else if (words[0].equals("MEASURE")) {
          load.measuring = true;
        } else if (words[0].equals("STATS")) {
          out.println(load.stats());
        } else if (words[0].equals("STOP")) {
          load.finish();
          out.println(load.stats());
        } else {
          out.println("{\"error\":\"unknown command\"}");
        }
      }
    } catch (Exception e) {
      System.out.println("connection ended: " + e);
    } finally {
      if (load != null) load.running = false;
    }
  }

  private static final class Load extends Thread {
    final String bootstrap;
    final String topic;
    final int partitions;
    final boolean window;
    final long target;
    final byte[][] values;
    final boolean large;
    final AtomicLongArray handled;
    final AtomicLongArray acked;
    final AtomicLongArray lowestLag;
    final AtomicLong errors = new AtomicLong();
    volatile String lastError = "";
    volatile boolean running = true;
    volatile boolean measuring = false;
    volatile long lagSamples;
    volatile long emptySamples;

    Load(String bootstrap, String[] words) {
      this.bootstrap = bootstrap;
      topic = words[1];
      partitions = Integer.parseInt(words[2]);
      int[] sizes = Arrays.stream(words[3].split(",")).mapToInt(Integer::parseInt).toArray();
      window = words[4].equals("WINDOW");
      target = Long.parseLong(words[5]);
      large = sizes[0] > LARGE_VALUE;
      values = new byte[VALUES_PER_SIZE * sizes.length][];
      Random random = new Random(42);
      for (int i = 0; i < values.length; i++) values[i] = json(i, sizes[i % sizes.length], random);
      handled = new AtomicLongArray(partitions);
      acked = new AtomicLongArray(partitions);
      lowestLag = new AtomicLongArray(partitions);
      for (int p = 0; p < partitions; p++) lowestLag.set(p, Long.MAX_VALUE);
    }

    /** A JSON object padded with random letters to exactly `size` bytes. */
    static byte[] json(int id, int size, Random random) {
      StringBuilder text = new StringBuilder();
      text.append("{\"id\":").append(id);
      text.append(",\"type\":\"page_view\",\"ok\":true,\"amount\":").append(random.nextInt(1000));
      text.append(",\"tags\":[\"web\",\"eu\"],\"padding\":\"");
      while (text.length() < size - 2) text.append((char) ('a' + random.nextInt(26)));
      return text.append("\"}").toString().getBytes(StandardCharsets.UTF_8);
    }

    void progress(String[] words) {
      for (int p = 0; p < partitions; p++) handled.set(p, Long.parseLong(words[p + 1]));
    }

    @Override
    public void run() {
      Thread[] senders = new Thread[large ? 4 : 1];
      for (int i = 0; i < senders.length; i++) {
        int first = i;
        senders[i] = new Thread(() -> send(first, senders.length));
        senders[i].start();
      }
      try {
        while (running) {
          Thread.sleep(100);
          if (measuring) sampleLag();
        }
        for (Thread sender : senders) sender.join();
      } catch (InterruptedException e) {
        running = false;
      }
    }

    void sampleLag() {
      boolean empty = false;
      for (int p = 0; p < partitions; p++) {
        long lag = acked.get(p) - handled.get(p);
        lowestLag.set(p, Math.min(lowestLag.get(p), lag));
        if (lag <= 0) empty = true;
      }
      lagSamples++;
      if (empty) emptySamples++;
    }

    /** Sends to every `step`th partition from `first`, each from this thread's own producer. */
    void send(int first, int step) {
      long[] sent = new long[partitions];
      long least = window ? Math.max(1, target / 16) : 1;
      byte[] key = new byte[8];
      try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(settings())) {
        long startedAt = System.nanoTime();
        while (running) {
          double elapsed = (System.nanoTime() - startedAt) / 1e9;
          boolean idle = true;
          for (int p = first; p < partitions; p += step) {
            long goal = window ? handled.get(p) + target : (long) (target * elapsed / partitions);
            long due = goal - sent[p];
            if (due < least) continue;
            idle = false;
            long end = sent[p] + (window ? Math.min(due, least * 2) : due);
            for (; sent[p] < end && running; sent[p]++) {
              byte[] value = values[(int) (sent[p] % values.length)];
              producer.send(new ProducerRecord<>(topic, p, key, value), (metadata, error) -> {
                if (error != null) failed(error);
                else acked.accumulateAndGet(metadata.partition(), metadata.offset() + 1, Math::max);
              });
            }
          }
          if (idle) Thread.sleep(1);
        }
      } catch (Exception e) {
        failed(e);
      }
    }

    void failed(Exception error) {
      lastError = error.toString();
      errors.incrementAndGet();
    }

    Properties settings() {
      Properties settings = new Properties();
      settings.put("bootstrap.servers", bootstrap);
      settings.put("key.serializer", ByteArraySerializer.class.getName());
      settings.put("value.serializer", ByteArraySerializer.class.getName());
      settings.put("acks", "all");
      settings.put("enable.idempotence", "true");
      settings.put("linger.ms", "5");
      settings.put("batch.size", large ? "524288" : "131072");
      settings.put("max.request.size", "10485760");
      settings.put("buffer.memory", "134217728");
      return settings;
    }

    void finish() throws InterruptedException {
      running = false;
      join();
    }

    String stats() {
      return "{\"acked\":" + acked
          + ",\"lowestLag\":" + lowestLag
          + ",\"lagSamples\":" + lagSamples
          + ",\"emptySamples\":" + emptySamples
          + ",\"errors\":" + errors
          + ",\"lastError\":\"" + lastError.replaceAll("[\\\\\"\\p{Cntrl}]", " ") + "\"}";
    }
  }
}
