package com.recetas.service;

import java.util.UUID;
import com.recetas.repository.ReservaOutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@EnableScheduling
@ConditionalOnProperty(name = "recetaya.outbox.enabled", havingValue = "true")
class ReservaOutboxDispatcher {
    private static final Logger LOG = LoggerFactory.getLogger(ReservaOutboxDispatcher.class);
    private final ReservaOutboxRepository outbox;
    private final ReservaStockPublisher publisher;

    ReservaOutboxDispatcher(ReservaOutboxRepository outbox, ReservaStockPublisher publisher,
                             @Value("${aws.sqs.reserva-url:}") String queueUrl) {
        if (queueUrl.isBlank()) {
            throw new IllegalArgumentException("Se requiere la cola de reservas para habilitar el outbox");
        }
        this.outbox = outbox;
        this.publisher = publisher;
    }

    @Scheduled(fixedDelayString = "${recetaya.outbox.interval-ms:3000}")
    void publicarPendientes() {
        for (int id : outbox.candidatos(10)) {
            var solicitud = outbox.reclamar(id, UUID.randomUUID().toString(), 45);
            if (solicitud == null) {
                continue;
            }
            String messageId;
            try {
                messageId = publisher.publicarReserva(solicitud.payload());
            } catch (RuntimeException error) {
                int demora = Math.min(300, 5 << Math.min(solicitud.intentos() - 1, 6));
                LOG.warn("Publicación aplazada receta={} intento={} demoraSegundos={} error={}",
                        id, solicitud.intentos(), demora, error.getClass().getSimpleName());
                outbox.reintentar(solicitud, demora);
                continue;
            }
            if (outbox.marcarEnviada(solicitud, messageId)) {
                LOG.info("Reserva publicada receta={} intento={}", id, solicitud.intentos());
            } else {
                LOG.warn("Acuse recibido tras renovar el reclamo receta={} intento={}", id, solicitud.intentos());
            }
        }
    }

    @Scheduled(fixedDelay = 60_000)
    void registrarPendientes() {
        var pendientes = outbox.pendientes();
        LOG.info("Outbox pendientes={} antiguedadMaxSegundos={}", pendientes.cantidad(), pendientes.antiguedadSegundos());
    }
}
