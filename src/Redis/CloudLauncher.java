package Redis;

public class CloudLauncher {
    public static void main(String[] args) throws Exception {
        // 1. Start the custom NIO Redis Engine on port 6379
        new Thread(() -> {
            try {
                Rediss.main(new String[]{"--port", "6379"});
            } catch (Exception e) {
                e.printStackTrace();
            }
        }).start();

        Thread.sleep(500);

        // 2. Start the Web & Mobile Owner Control Portal on port 8080 (or cloud $PORT)
        WebClient.main(args);
    }
}