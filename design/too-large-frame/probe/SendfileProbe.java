package probe;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;

/**
 * Checks whether bytes sent with a socket write followed by a file transfer arrive in order.
 *
 * <p>Usage: {@code java SendfileProbe.java <bind-host> <transfer|write> <rounds> [nonblocking]}.
 * The server sends a 38-byte header with {@code write}, then a small file with either {@code
 * FileChannel.transferTo} (sendfile on macOS and Linux) or a plain {@code write}. That is the
 * sequence Spark's {@code MessageWithHeader} uses for a stream response.
 */
public final class SendfileProbe {
  private static final byte[] HEADER =
      "HEADERHEADERHEADERHEADERHEADERHEADER!!".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] BODY =
      ("<?xml version=\"1.0\"?>\n<configuration><property><name>a</name></property>"
              + "</configuration>\n")
          .getBytes(StandardCharsets.US_ASCII);

  private SendfileProbe() {}

  /** Runs the probe and prints how many rounds arrived in order. */
  public static void main(String[] args) throws Exception {
    final String host = args[0];
    final boolean transfer = args[1].equals("transfer");
    final int rounds = Integer.parseInt(args[2]);
    final boolean nonBlocking = args.length > 3 && args[3].equals("nonblocking");
    Path file = Files.createTempFile("probe", ".xml");
    Files.write(file, BODY);

    byte[] expected = new byte[HEADER.length + BODY.length];
    System.arraycopy(HEADER, 0, expected, 0, HEADER.length);
    System.arraycopy(BODY, 0, expected, HEADER.length, BODY.length);

    int inOrder = 0;
    int bodyFirst = 0;
    int other = 0;
    try (ServerSocketChannel server = ServerSocketChannel.open()) {
      server.bind(new InetSocketAddress(host, 0));
      InetSocketAddress address = (InetSocketAddress) server.getLocalAddress();
      for (int round = 0; round < rounds; round++) {
        try (SocketChannel client = SocketChannel.open(address);
            SocketChannel accepted = server.accept()) {
          accepted.configureBlocking(!nonBlocking);
          send(accepted, file, transfer);
          accepted.shutdownOutput();
          byte[] received = readAll(client, expected.length);
          if (Arrays.equals(received, expected)) {
            inOrder++;
          } else if (startsWith(received, BODY)) {
            bodyFirst++;
          } else {
            other++;
            if (other <= 3) {
              System.out.println("other: " + new String(received, StandardCharsets.ISO_8859_1));
            }
          }
        }
      }
    }
    Files.delete(file);
    System.out.printf(
        "host=%s body=%s nonblocking=%s rounds=%d inOrder=%d bodyFirst=%d other=%d%n",
        host, args[1], nonBlocking, rounds, inOrder, bodyFirst, other);
  }

  private static void send(SocketChannel socket, Path file, boolean transfer) throws IOException {
    ByteBuffer header = ByteBuffer.wrap(HEADER);
    while (header.hasRemaining()) {
      socket.write(header);
    }
    try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
      if (transfer) {
        long position = 0;
        while (position < BODY.length) {
          position += channel.transferTo(position, BODY.length - position, socket);
        }
      } else {
        ByteBuffer body = ByteBuffer.wrap(BODY);
        while (body.hasRemaining()) {
          socket.write(body);
        }
      }
    }
  }

  private static byte[] readAll(SocketChannel socket, int expectedLength) throws IOException {
    ByteBuffer buffer = ByteBuffer.allocate(expectedLength * 3);
    while (buffer.hasRemaining() && socket.read(buffer) >= 0) {
      // Keep reading until the sender closes its side.
    }
    return Arrays.copyOf(buffer.array(), buffer.position());
  }

  private static boolean startsWith(byte[] data, byte[] prefix) {
    return data.length >= prefix.length
        && Arrays.equals(Arrays.copyOf(data, prefix.length), prefix);
  }
}
