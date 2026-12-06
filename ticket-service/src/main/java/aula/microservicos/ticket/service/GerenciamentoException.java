package aula.microservicos.ticket.service;

import java.util.HashMap;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestControllerAdvice
public class GerenciamentoException {

    @ResponseStatus(HttpStatus.NOT_FOUND)
    @ExceptionHandler(ChamadoInexistenteException.class)
    public Map<String, String> handleChamadoInexistente(ChamadoInexistenteException e) {
        return Map.of("erro", "Chamado não localizado!");
    }

    // Especifico para validação de campos
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    @ExceptionHandler(MethodArgumentNotValidException.class)
    public Map<String, String> handleMethodArgumentNotValid(MethodArgumentNotValidException ex) {
        Map<String, String> errors = new HashMap<String, String>();
        ex.getBindingResult().getFieldErrors()
                .forEach(error -> errors.put(error.getField(), error.getDefaultMessage()));
        return errors;
    }

    // JSON mal formado ou valor de enum inválido (ex.: categoria = "COMERCIAL")
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public Map<String, String> handleMessageNotReadable(HttpMessageNotReadableException ex) {
        return Map.of("erro", "Corpo da requisição inválido. Verifique o JSON e os valores permitidos (categoria: TECNICO ou FINANCEIRO)");
    }

    // parâmetro de URL inválido (ex.: /api/chamados/abc ou ?categoria=XPTO)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public Map<String, String> handleTypeMismatch(MethodArgumentTypeMismatchException ex) {
        return Map.of("erro", "Valor inválido para o parâmetro " + ex.getName());
    }

}
