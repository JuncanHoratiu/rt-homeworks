package ssatr.device;

import java.util.Locale;
import java.util.concurrent.BlockingQueue;

/**
 * TASK SPORADIC: tratează alarmele de temperatură.
 *
 * Evenimentele sosesc în coada alarmEvents (puse de taskul periodic).
 * Intervalul minim între sosiri este MIN_INTERARRIVAL_MS: între două eliberări
 * ale taskului (două alarme publicate) trebuie să treacă cel puțin atât.
 * Intervalul este impus de cod: evenimentele care sosesc mai des sunt
 * respinse, ca să nu fie inundat brokerul.
 */
public class SporadicAlarmTask implements Runnable {

    static final long MIN_INTERARRIVAL_MS = 5000;

    private final String deviceId;
    private final MqttConnection mqtt;
    private final BlockingQueue<Double> alarmEvents;
    private final PeriodicTelemetryTask periodicTask;

    public SporadicAlarmTask(String deviceId, MqttConnection mqtt, BlockingQueue<Double> alarmEvents, PeriodicTelemetryTask periodicTask) {
        this.deviceId = deviceId;
        this.mqtt = mqtt;
        this.alarmEvents = alarmEvents;
        this.periodicTask = periodicTask;
    }

    @Override
    public void run() {
        // TODO 2: implementați taskul sporadic:
        //   - așteptați un eveniment: alarmEvents.take()
        //   - dacă de la ultima eliberare au trecut mai puțin de
        //     MIN_INTERARRIVAL_MS, respingeți evenimentul (afișați un mesaj)
        //   - altfel publicați pe Config.alarmTopic(deviceId) mesajul
        //     "deviceId;timestamp;temperatura;prag"
        //     (pragul curent poate fi transmis împreună cu temperatura sau
        //      citit din PeriodicTelemetryTask; alegeți și justificați în raport)
        //
        long lastReleaseTime = 0; // Păstrează momentul ultimei alarme trimise
while (!Thread.currentThread().isInterrupted()) {
    try {
        Double temperatura = alarmEvents.take();
        long now = System.currentTimeMillis();
        if (now - lastReleaseTime < MIN_INTERARRIVAL_MS) {
            System.out.println("[" + deviceId + "] Alarma respinsă: a sosit prea repede (interval < " + MIN_INTERARRIVAL_MS + " ms)");
            continue; // Sărim peste publicare și așteptăm următorul eveniment
        }
        lastReleaseTime = now;
        double prag = periodicTask.getThreshold(); // <-- Atenție: ajustează aici în funcție de cum e declarat pragul în proiectul tău
        String payload = String.format(Locale.US, "%s;%d;%.2f;%.2f", deviceId, now, temperatura, prag);
        mqtt.publish(Config.alarmTopic(deviceId), payload);
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
    } catch (Exception e) {
        System.err.println("Eroare în SporadicAlarmTask: " + e.getMessage());
    }
}
    }
}
