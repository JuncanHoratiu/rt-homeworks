package ssatr.service;

import java.util.HashMap;
import java.util.Map;
/**
 * Ultima stare cunoscută a fiecărui device: ultima temperatură, momentul
 * ultimului mesaj, numărul de alarme etc.
 *
 * Este actualizată de thread-urile MessageProcessor și citită de CommandConsole,
 * deci accesul trebuie sincronizat.
 */
public class Dashboard {

    private static class DeviceState {
        double temperature;
        long lastTimestamp;
        int alarmCount;
    }
    private final Map<String, DeviceState> states = new HashMap<>();
    public synchronized void updateTelemetry(String deviceId, double temp, long timestamp) {
        DeviceState state = states.computeIfAbsent(deviceId, k -> new DeviceState());
        state.temperature = temp;
        state.lastTimestamp = timestamp;
    }
    public synchronized void incrementAlarms(String deviceId) {
        DeviceState state = states.computeIfAbsent(deviceId, k -> new DeviceState());
        state.alarmCount++;
    }
    /** Afișează un tabel cu starea tuturor device-urilor. */
    public synchronized void print() {
        System.out.println("\nDEVICE       TEMP      ULTIMUL MESAJ    ALARME");
        System.out.println("----------------------------------------------");
        if (states.isEmpty()) {
            System.out.println("Niciun device înregistrat momentan.");
            return;
        }
        long now = System.currentTimeMillis();
        for (Map.Entry<String, DeviceState> entry : states.entrySet()) {
            String deviceId = entry.getKey();
            DeviceState state = entry.getValue();
            long secInUrma = (now - state.lastTimestamp) / 1000;
            System.out.printf("%-12s %-9.2f acum %d s \t %d%n", deviceId, state.temperature, secInUrma, state.alarmCount);
        }
    }
}
