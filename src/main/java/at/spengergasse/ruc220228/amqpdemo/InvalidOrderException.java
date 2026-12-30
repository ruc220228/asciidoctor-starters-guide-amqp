package at.spengergasse.ruc220228.amqpdemo;

public class InvalidOrderException extends RuntimeException {

    public InvalidOrderException(String message) {
        super(message);
    }

}
