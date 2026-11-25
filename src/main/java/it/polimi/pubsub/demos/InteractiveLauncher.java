package it.polimi.pubsub.demos;

import it.polimi.pubsub.broker.Broker;
import it.polimi.pubsub.broker.components.BrokerRole;
import it.polimi.pubsub.client.Client;
import it.polimi.pubsub.utils.ConsoleAppender;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;

public class InteractiveLauncher {
    public static void main(String[] args) {
        Scanner scanner = new Scanner(System.in);
        System.out.println("[Launcher] Select node type:\n1 - Broker\n2 - Publisher\n3 - Subscriber");
        int choice = scanner.nextInt();
        scanner.nextLine();

        try {
            if (choice == 1) {
                startBroker(scanner);
            } else if (choice == 2) {
                startPublisher(scanner);
            } else if (choice == 3) {
                startSubscriber(scanner);
            }
        } catch (Exception e) {
            System.err.println("[Launcher] Fatal error: " +  e.getMessage());
        }
    }

    private static void startBroker(Scanner scanner) throws Exception {
        System.out.print("[Launcher] Broker ID: ");
        String id = scanner.nextLine();
        System.out.print("[Launcher] Broker Port: ");
        int brokerPort = scanner.nextInt();
        System.out.print("[Launcher] Client Port: ");
        int clientPort = scanner.nextInt();
        scanner.nextLine();

        String walPath = "data/" + id + "_wal.log";
        String offlinePath = "data/" + id + "_offline";

        System.out.print("[Launcher] Do you want to clean old data and start fresh? (y/n): ");
        String clean = scanner.nextLine();

        if ("y".equalsIgnoreCase(clean)) {
            File walFile = new File(walPath);
            if (walFile.exists()) {
                walFile.delete();
            }

            File offlineDir = new File(offlinePath);
            if (offlineDir.exists()) {
                deleteDirectory(offlineDir);
            }
            System.out.println("[Launcher] Old data cleared successfully.");
        }

        Broker broker = new Broker(id, brokerPort, clientPort, walPath, offlinePath);
        broker.run();

        ConsoleAppender.asyncMessage("Broker started. Commands: 'create', 'join <IP> <PORT>', " +
                "'bridge <IP> <PORT>', 'crash', 'resurrect <IP> <PORT>'");

        while (true) {
            ConsoleAppender.printPrompt("Broker > ");
            String cmd = scanner.nextLine();
            ConsoleAppender.clearPrompt();

            if ("create".equals(cmd)) {
                broker.createCluster();
            } else if (cmd.startsWith("join")) {
                String[] parts = cmd.split(" ");
                broker.joinCluster(parts[1], Integer.parseInt(parts[2]));
            } else if (cmd.startsWith("bridge")) {
                // Checked here, not in connectToPeer: joins, Raft peers and bridge re-dials use it too
                if (broker.getRole() != BrokerRole.LEADER) {
                    ConsoleAppender.asyncMessage(String.format("[Launcher] Bridge refused: only the leader can bridge (this broker is %s)", broker.getRole()));
                    continue;
                }
                String[] parts = cmd.split(" ");
                broker.connectToPeer(parts[1], Integer.parseInt(parts[2]));
                ConsoleAppender.asyncMessage(String.format("[Launcher] Bridge established with %s:%s", parts[1], parts[2]));
            } else if ("crash".equals(cmd)) {
                broker.crash();
                ConsoleAppender.asyncMessage("[Launcher] Broker crashed. Network disconnected and state paused.");
            } else if (cmd.startsWith("resurrect")) {
                String[] parts = cmd.split(" ");
                if (parts.length < 3) {
                    ConsoleAppender.asyncMessage("[Launcher] Usage: resurrect <Peer IP> <Peer Broker Port>");
                } else {
                    broker.resurrect(parts[1], Integer.parseInt(parts[2]));
                    ConsoleAppender.asyncMessage("[Launcher] Resurrect command issued.");
                }
            } else {
                ConsoleAppender.asyncMessage("[Launcher] Unknown command.");
            }
        }
    }

    private static void deleteDirectory(File directoryToBeDeleted) {
        File[] allContents = directoryToBeDeleted.listFiles();
        if (allContents != null) {
            for (File file : allContents) {
                deleteDirectory(file);
            }
        }
        directoryToBeDeleted.delete();
    }

    private static void startPublisher(Scanner scanner) throws Exception {
        Client client = setupClient(scanner, "Publisher");

        while (true) {
            ConsoleAppender.printPrompt("[Launcher - Publisher] Topic (or 'exit') > ");
            String topic = scanner.nextLine();
            ConsoleAppender.clearPrompt();

            if ("exit".equals(topic)) break;

            ConsoleAppender.printPrompt("Payload > ");
            String payload = scanner.nextLine();
            ConsoleAppender.clearPrompt();

            client.publish(topic, payload.getBytes());
            ConsoleAppender.asyncMessage("[Launcher - Publisher] Message sent to topic: " + topic);
        }

        client.disconnect();
    }

    private static void startSubscriber(Scanner scanner) throws Exception {
        Client client = setupClient(scanner, "Subscriber");

        while (true) {
            ConsoleAppender.printPrompt("[Launcher - Subscriber] Topic (or 'exit') > ");
            String topic = scanner.nextLine();
            ConsoleAppender.clearPrompt();

            if ("exit".equals(topic)) break;

            ConsoleAppender.printPrompt("[Launcher - Subscriber] Is this a DURABLE subscription? (y/n) > ");
            String durableChoice = scanner.nextLine();
            ConsoleAppender.clearPrompt();

            if ("y".equalsIgnoreCase(durableChoice)) {
                client.subscribeDurable(topic);
                ConsoleAppender.asyncMessage("[Launcher - Subscriber] Subscribed (DURABLE) to topic: " + topic);
            } else {
                client.subscribe(topic);
                ConsoleAppender.asyncMessage("[Launcher - Subscriber] Subscribed (EPHEMERAL) to topic: " + topic);
            }
        }

        client.disconnect();
    }

    private static Client setupClient(Scanner scanner, String type) throws Exception {
        System.out.print("[Launcher] " + type + " ID: ");
        String id = scanner.nextLine();

        System.out.print("[Launcher] How many broker's addresses? ");
        int brokerAddresses = scanner.nextInt();
        scanner.nextLine();

        List<Client.Address> addresses = new ArrayList<Client.Address>();

        String ip = " ";
        int port = -1;

        for (int i = 0; i < brokerAddresses; i++) {
            System.out.print("[Launcher] Broker IP: ");
            ip = scanner.nextLine();
            System.out.print("[Launcher] Broker Client Port: ");
            port = scanner.nextInt();
            scanner.nextLine();
            addresses.add(new Client.Address(ip, port));
        }

        if (brokerAddresses == 1) {
            Client client = new Client(id, ip, port);
            client.connect();
            return client;
        } else {
            Client client = new Client(id, addresses);
            client.connect();
            return client;
        }
    }
}