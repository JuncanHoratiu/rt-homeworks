package ssatr.service;

import java.util.concurrent.BlockingQueue;

/**
 * Preia mesajele de un anumit tip ("telemetry", "alarm" sau "status") din coada
 * inbox, le salvează și actualizează dashboard-ul.
 *
 * Formatul mesajelor (câmpuri separate prin ";"):
 *   telemetry:  deviceId;timestamp;temperatura
 *   alarm:      deviceId;timestamp;temperatura;prag
 *   status:     deviceId;timestamp;text
 */
public class MessageProcessor implements Runnable {

    private final String kind;
    private final BlockingQueue<String> inbox;
    private final CsvStorage storage;
    private final Dashboard dashboard;

    public MessageProcessor(String kind, BlockingQueue<String> inbox, CsvStorage storage, Dashboard dashboard) {
        this.kind = kind;
        this.inbox = inbox;
        this.storage = storage;
        this.dashboard = dashboard;
    }

    @Override
        public void run() {
            // TODO 4: într-o buclă:
            //   - preluați un mesaj: inbox.take()
            //   - salvați mesajul în fișierul CSV: storage.append(kind, mesaj)
            //     (CsvStorage este gata implementată)
            //   - actualizați dashboard-ul, în funcție de kind
            //   - alarmele și confirmările se afișează imediat în consolă
            //   - un mesaj greșit (format invalid) nu trebuie să oprească thread-ul
        while (!Thread.currentThread().isInterrupted()) {
            try {
                String mesaj = inbox.take();
                storage.append(kind, mesaj);
                try {
                    String[] parts = mesaj.split(";");
                    if (parts.length < 3) {
                        throw new IllegalArgumentException("Format invalid (prea puține câmpuri)");
                    }

                    String deviceId = parts[0];
                    long timestamp = Long.parseLong(parts[1]);
                    if ("telemetry".equals(kind)) {
                        double temperatura = Double.parseDouble(parts[2]);
                        dashboard.updateTelemetry(deviceId, temperatura, timestamp);
                    } else if ("alarm".equals(kind)) {
                        System.out.println("\n[ALARMĂ] " + mesaj);
                        dashboard.incrementAlarms(deviceId);
                    } else if ("status".equals(kind)) {
                        System.out.println("\n[STATUS] " + mesaj);
                    }
                } catch (Exception e) {
                    System.err.println("Eroare la procesarea mesajului (" + kind + "): " + mesaj + " - " + e.getMessage());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }
}
