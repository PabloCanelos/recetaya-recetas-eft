package com.recetas.repository;

import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class ReservaOutboxRepository {
    private final JdbcTemplate jdbc;

    public ReservaOutboxRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void crear(int recetaId, String payload) {
        jdbc.update("INSERT INTO reserva_outbox (receta_id, payload) VALUES (?, ?)", recetaId, payload);
    }

    public boolean existe(int recetaId) {
        return Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM reserva_outbox WHERE receta_id = ?)", Boolean.class, recetaId));
    }

    public List<Integer> candidatos(int limite) {
        return jdbc.queryForList("""
                SELECT receta_id FROM reserva_outbox
                WHERE enviado_en IS NULL AND proximo_intento <= CURRENT_TIMESTAMP(6)
                  AND (reclamo_hasta IS NULL OR reclamo_hasta <= CURRENT_TIMESTAMP(6))
                ORDER BY proximo_intento, receta_id LIMIT ?
                """, Integer.class, limite);
    }

    public Solicitud reclamar(int id, String token, int segundos) {
        int filas = jdbc.update("""
                UPDATE reserva_outbox
                SET token_reclamo = ?, reclamo_hasta = TIMESTAMPADD(SECOND, ?, CURRENT_TIMESTAMP(6)),
                    intentos = intentos + 1
                WHERE receta_id = ? AND enviado_en IS NULL AND proximo_intento <= CURRENT_TIMESTAMP(6)
                  AND (reclamo_hasta IS NULL OR reclamo_hasta <= CURRENT_TIMESTAMP(6))
                """, token, segundos, id);
        if (filas == 0) {
            return null;
        }
        return jdbc.query("""
                SELECT payload, intentos FROM reserva_outbox WHERE receta_id = ? AND token_reclamo = ?
                """, (rs, row) -> new Solicitud(id, token, rs.getString("payload"), rs.getInt("intentos")),
                id, token).stream().findFirst().orElse(null);
    }

    public boolean marcarEnviada(Solicitud solicitud, String messageId) {
        return jdbc.update("""
                UPDATE reserva_outbox
                SET enviado_en = CURRENT_TIMESTAMP(6), mensaje_sqs = ?, token_reclamo = NULL, reclamo_hasta = NULL
                WHERE receta_id = ? AND token_reclamo = ? AND enviado_en IS NULL
                """, messageId, solicitud.id(), solicitud.token()) == 1;
    }

    public void reintentar(Solicitud solicitud, int segundos) {
        jdbc.update("""
                UPDATE reserva_outbox
                SET proximo_intento = TIMESTAMPADD(SECOND, ?, CURRENT_TIMESTAMP(6)),
                    token_reclamo = NULL, reclamo_hasta = NULL
                WHERE receta_id = ? AND token_reclamo = ? AND enviado_en IS NULL
                """, segundos, solicitud.id(), solicitud.token());
    }

    public Pendientes pendientes() {
        return jdbc.queryForObject("""
                SELECT COUNT(*) AS cantidad,
                       COALESCE(TIMESTAMPDIFF(SECOND, MIN(creado_en), CURRENT_TIMESTAMP(6)), 0) AS antiguedad
                FROM reserva_outbox WHERE enviado_en IS NULL
                """, (rs, row) -> new Pendientes(rs.getLong("cantidad"), rs.getLong("antiguedad")));
    }

    public record Solicitud(int id, String token, String payload, int intentos) {}
    public record Pendientes(long cantidad, long antiguedadSegundos) {}
}
