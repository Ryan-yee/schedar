package dev.schedar.sdk;

/** Structured exception returned by task handlers to control failure codes and exit codes. */
public class HandlerException extends RuntimeException {
    private final String code;
    private final String detail;
    private final Integer exitCode;

    public HandlerException(String code, String message) {
        this(code, message, null);
    }

    public HandlerException(String code, String message, Integer exitCode) {
        super("[" + code + "] " + message);
        this.code = code == null || code.isBlank() ? "HANDLER_ERROR" : code;
        this.detail = message == null ? "" : message;
        this.exitCode = exitCode;
    }

    public String code() {
        return code;
    }

    public String detail() {
        return detail;
    }

    public Integer exitCode() {
        return exitCode;
    }

    public static HandlerException canceled(String message) {
        return new HandlerException("CANCELED", message);
    }

    public static HandlerException invalidInput(String message) {
        return new HandlerException("INVALID_INPUT", message);
    }
}
