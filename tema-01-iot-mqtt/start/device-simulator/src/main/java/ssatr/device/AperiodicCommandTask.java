package ssatr.device;

import java.util.Locale;
import java.util.concurrent.BlockingQueue;

/**
 * TASK APERIODIC: execută comenzile primite de la business service.
 *
 * Comenzile sosesc oricând, pe MQTT, fără un interval minim între ele, și sunt
 * puse în coada commands. Fiecare comandă eliberează un job al taskului.
 * Comenzi care trebuie suportate:
 *
 *   SET_INTERVAL <ms>       schimbă perioada T a taskului periodic
 *   SET_THRESHOLD <valoare> schimbă pragul de alarmă
 *   RESET                   readuce senzorul la valoarea inițială
 *   STATUS                  raportează perioada și pragul curente
 *
 * După executarea fiecărei comenzi, device-ul publică pe Config.statusTopic(deviceId)
 * o confirmare: "deviceId;timestamp;text", de exemplu
 * "device-1;1727600000000;OK SET_INTERVAL 1000".
 */
public class AperiodicCommandTask implements Runnable {

    private final String deviceId;
    private final TemperatureSensor sensor;
    private final MqttConnection mqtt;
    private final BlockingQueue<String> commands;
    private final PeriodicTelemetryTask periodic;

    public AperiodicCommandTask(String deviceId, TemperatureSensor sensor, MqttConnection mqtt,
                                BlockingQueue<String> commands, PeriodicTelemetryTask periodic) {
        this.deviceId = deviceId;
        this.sensor = sensor;
        this.mqtt = mqtt;
        this.commands = commands;
        this.periodic = periodic;
    }

    @Override
    public void run() {
        // TODO 3: implementați taskul aperiodic:
        //   - preluați comenzile din coadă: commands.take()
        //   - separați numele comenzii de parametru: command.split(" ")
        //   - executați comanda (periodic.setPeriodMs(...), sensor.reset() etc.)
        //   - publicați confirmarea pe Config.statusTopic(deviceId)
        //   - o comandă necunoscută sau un parametru invalid nu trebuie să
        //     oprească taskul: publicați "ERROR <motiv>"
        //
        while (!Thread.currentThread().isInterrupted()) {
    try {
        String rawCommand = commands.take();
        String[] parts = rawCommand.trim().split(" ");
        String commandName = parts[0].toUpperCase();
        String responseText;

        try {
            switch (commandName) {
                case "SET_INTERVAL":
                    if (parts.length < 2) throw new IllegalArgumentException("Lipsește parametrul (ms)");
                    long newInterval = Long.parseLong(parts[1]);
                    periodic.setPeriodMs(newInterval);
                    responseText = "OK " + rawCommand;
                    break;
                    
                case "SET_THRESHOLD":
                    if (parts.length < 2) throw new IllegalArgumentException("Lipsește parametrul (valoare)");
                    double newThreshold = Double.parseDouble(parts[1]);
                    periodic.setThreshold(newThreshold);
                    responseText = "OK " + rawCommand;
                    break;
                    
                case "RESET":
                    sensor.reset();
                    responseText = "OK RESET";
                    break;
                    
                case "STATUS":
                    long currentPeriod = periodic.getPeriodMs();
                    double currentThreshold = periodic.getThreshold();
                    responseText = "OK STATUS T=" + currentPeriod + " Prag=" + currentThreshold;
                    break;
                    
                default:
                    responseText = "ERROR Comandă necunoscută: " + commandName;
                    break;
            }
        } catch (NumberFormatException e) {
            responseText = "ERROR Parametru invalid pentru " + commandName;
        } catch (Exception e) {
            responseText = "ERROR " + e.getMessage();
        }

        long timestamp = System.currentTimeMillis();
        String payload = String.format(Locale.US, "%s;%d;%s", deviceId, timestamp, responseText);
        
        mqtt.publish(Config.statusTopic(deviceId), payload);
        
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
    } catch (Exception e) {
        System.err.println("Eroare neașteptată în AperiodicCommandTask: " + e.getMessage());
    }
}
    }
}
