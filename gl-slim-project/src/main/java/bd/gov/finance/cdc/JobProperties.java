package bd.gov.finance.cdc;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Properties;

public class JobProperties implements Serializable {
    private final Properties properties;

    private JobProperties(Properties properties) {
        this.properties = properties;
    }

    public static JobProperties load(String[] args) throws IOException {
        Properties props = new Properties();
        try (InputStream in = JobProperties.class.getClassLoader().getResourceAsStream("application.properties")) {
            if (in != null) {
                props.load(in);
            }
        }

        String configPath = null;
        Properties overrides = new Properties();
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if ("--config".equals(arg)) {
                configPath = requireValue(args, ++i, "--config");
            } else if (arg.startsWith("--config=")) {
                configPath = arg.substring("--config=".length());
            } else if (arg.startsWith("--")) {
                String keyValue = arg.substring(2);
                int equalsAt = keyValue.indexOf('=');
                if (equalsAt >= 0) {
                    overrides.setProperty(keyValue.substring(0, equalsAt), keyValue.substring(equalsAt + 1));
                } else {
                    overrides.setProperty(keyValue, requireValue(args, ++i, arg));
                }
            }
        }

        if (configPath != null && !configPath.isBlank()) {
            try (InputStream in = Files.newInputStream(Path.of(configPath))) {
                props.load(in);
            }
        }

        props.putAll(overrides);
        return new JobProperties(props);
    }

    private static String requireValue(String[] args, int index, String option) {
        if (index >= args.length) {
            throw new IllegalArgumentException("Missing value for " + option);
        }
        return args[index];
    }

    public String get(String propertyKey, String envKey, String fallback) {
        String envValue = System.getenv(envKey);
        if (envValue != null && !envValue.isBlank()) {
            return envValue.trim();
        }
        String value = properties.getProperty(propertyKey);
        return value == null || value.isBlank() ? fallback : value.trim();
    }

    public int getInt(String propertyKey, String envKey, int fallback) {
        return Integer.parseInt(get(propertyKey, envKey, Integer.toString(fallback)));
    }

    public long getLong(String propertyKey, String envKey, long fallback) {
        return Long.parseLong(get(propertyKey, envKey, Long.toString(fallback)));
    }

    public short getShort(String propertyKey, String envKey, short fallback) {
        return Short.parseShort(get(propertyKey, envKey, Short.toString(fallback)));
    }

    public Integer getOptionalPositiveInt(String propertyKey, String envKey) {
        String value = get(propertyKey, envKey, "");
        if (value.isBlank() || "null".equalsIgnoreCase(value)) {
            return null;
        }
        int parsed = Integer.parseInt(value);
        if (parsed <= 0) {
            throw new IllegalArgumentException(propertyKey + " must be greater than zero");
        }
        return parsed;
    }

    public Duration getDurationMillis(String propertyKey, String envKey, long fallbackMillis) {
        return Duration.ofMillis(getLong(propertyKey, envKey, fallbackMillis));
    }
}
