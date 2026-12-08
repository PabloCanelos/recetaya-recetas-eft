package com.recetas.service;

import com.recetas.controller.RecetaController;
import com.recetas.dto.DetalleRecetaRequestDTO;
import com.recetas.dto.RecetaRequestDTO;
import com.recetas.entity.RecetaEntity;
import com.recetas.repository.ReservaOutboxRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.jdbc.Sql;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@SpringBootTest(properties = {
        "aws.sqs.reserva-url=https://example.invalid/test",
        "recetaya.outbox.enabled=false"
})
@EnabledIfEnvironmentVariable(named = "RECETAYA_OUTBOX_TEST_DB", matches = "true")
@Sql("/db/reserva-outbox.sql")
class ReservaOutboxIntegrationTest {
    @Autowired RecetaController controller;
    @Autowired RecetaService recetas;
    @MockitoSpyBean ReservaOutboxRepository outbox;
    @Autowired JdbcTemplate jdbc;
    @Autowired JsonMapper mapper;
    @Autowired TransactionTemplate transaction;
    @MockitoBean ReservaStockPublisher publisher;

    @Test
    void recetaYOutboxParticipanEnElMismoRollback() {
        String paciente = "EFT rollback " + UUID.randomUUID();
        transaction.executeWithoutResult(status -> {
            var receta = recetas.crearReceta(dto(paciente));
            assertTrue(outbox.existe(receta.getId()));
            status.setRollbackOnly();
        });
        assertEquals(0L, jdbc.queryForObject(
                "SELECT COUNT(*) FROM recetas WHERE paciente_nombre = ?", Long.class, paciente));
        assertEquals(0L, jdbc.queryForObject("""
                SELECT COUNT(*) FROM reserva_outbox o
                LEFT JOIN recetas r ON r.id=o.receta_id WHERE r.id IS NULL
                """, Long.class));
        verifyNoInteractions(publisher);
    }

    @Test
    void falloDeInsercionDelOutboxRevierteLaReceta() {
        String paciente = "EFT fallo de escritura " + UUID.randomUUID();
        var falla = new org.springframework.dao.DataIntegrityViolationException("fallo de escritura simulado");
        doThrow(falla).when(outbox).crear(anyInt(), anyString());
        assertThrows(org.springframework.dao.DataIntegrityViolationException.class,
                () -> recetas.crearReceta(dto(paciente)));
        assertEquals(0L, jdbc.queryForObject(
                "SELECT COUNT(*) FROM recetas WHERE paciente_nombre = ?", Long.class, paciente));
        verifyNoInteractions(publisher);
    }

    @Test
    void responde201MientrasElPublicadorDeOtraRecetaEstaBloqueado() throws Exception {
        insertar();
        var dispatcher = dispatcher();
        var inicio = new CountDownLatch(1);
        var permitir = new CountDownLatch(1);
        when(publisher.publicarReserva(anyString())).thenAnswer(call -> {
            inicio.countDown();
            assertTrue(permitir.await(12, TimeUnit.SECONDS));
            return "mensaje-sintetico";
        });
        try (var executor = Executors.newSingleThreadExecutor()) {
            var pendiente = executor.submit(dispatcher::publicarPendientes);
            try {
                assertTrue(inicio.await(5, TimeUnit.SECONDS));
                var respuesta = assertTimeout(Duration.ofSeconds(4),
                        () -> controller.crearReceta(dto("EFT emisión concurrente")));
                assertEquals(HttpStatus.CREATED, respuesta.getStatusCode());
                var receta = assertInstanceOf(RecetaEntity.class, respuesta.getBody());
                var json = mapper.readTree(jdbc.queryForObject(
                        "SELECT payload FROM reserva_outbox WHERE receta_id = ?", String.class, receta.getId()));
                assertEquals(receta.getId(), json.path("idReceta").asInt());
                assertEquals(7, json.path("idSucursal").asInt());
                assertEquals(9, json.path("medicamentos").get(0).path("idMedicamento").asInt());
            } finally {
                permitir.countDown();
            }
            pendiente.get(8, TimeUnit.SECONDS);
        }
    }

    @Test
    void dosReplicasCompitenYUnReclamoVencidoPuedeRecuperarse() throws Exception {
        int id = insertar();
        var go = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> { go.await(); return outbox.reclamar(id, "primera", 45); });
            var second = executor.submit(() -> { go.await(); return outbox.reclamar(id, "segunda", 45); });
            go.countDown();
            var one = first.get(10, TimeUnit.SECONDS);
            var two = second.get(10, TimeUnit.SECONDS);
            assertTrue((one == null) != (two == null));
            var old = one == null ? two : one;
            jdbc.update("UPDATE reserva_outbox SET reclamo_hasta = CURRENT_TIMESTAMP(6) WHERE receta_id = ?", id);
            var restored = assertNotNullSolicitud(outbox.reclamar(id, "recuperada", 45));
            assertEquals(2, restored.intentos());
            assertFalse(outbox.marcarEnviada(old, "acuse-obsoleto"));
            assertTrue(outbox.marcarEnviada(restored, "acuse-valido"));
        }
    }

    @Test
    void fallaElPrimerEnvioYUnNuevoDispatcherRecuperaLaFila() {
        int id = insertar();
        when(publisher.publicarReserva(anyString()))
                .thenThrow(new IllegalStateException("SQS simulado"))
                .thenReturn("mensaje-recuperado");
        dispatcher().publicarPendientes();
        assertEquals(1, estadoInt(id, "intentos"));
        assertEquals(0, estadoInt(id, "enviado_en IS NOT NULL"));
        assertEquals(1, estadoInt(id, "proximo_intento > CURRENT_TIMESTAMP(6)"));
        assertEquals(1, estadoInt(id, "token_reclamo IS NULL"));
        jdbc.update("UPDATE reserva_outbox SET proximo_intento = CURRENT_TIMESTAMP(6) WHERE receta_id = ?", id);
        dispatcher().publicarPendientes();
        assertEquals(2, estadoInt(id, "intentos"));
        assertEquals(1, estadoInt(id, "enviado_en IS NOT NULL"));
    }

    @Test
    void conservaMismoMensajeAlRepetirDespuesDeUnAcuseNoRegistrado() {
        int id = insertar();
        var primero = assertNotNullSolicitud(outbox.reclamar(id, "primer-reclamo", 45));
        when(publisher.publicarReserva(anyString())).thenReturn("primer-ack", "segundo-ack");
        publisher.publicarReserva(primero.payload());
        jdbc.update("UPDATE reserva_outbox SET reclamo_hasta = CURRENT_TIMESTAMP(6) WHERE receta_id = ?", id);
        dispatcher().publicarPendientes();
        verify(publisher, times(2)).publicarReserva(primero.payload());
        assertEquals(1, estadoInt(id, "enviado_en IS NOT NULL"));
    }

    private static ReservaOutboxRepository.Solicitud assertNotNullSolicitud(
            ReservaOutboxRepository.Solicitud solicitud) {
        assertNotNull(solicitud);
        return solicitud;
    }

    private ReservaOutboxDispatcher dispatcher() {
        return new ReservaOutboxDispatcher(outbox, publisher, "https://example.invalid/test");
    }

    private Integer insertar() {
        return recetas.crearReceta(dto("EFT " + UUID.randomUUID())).getId();
    }

    private int estadoInt(int id, String columna) {
        return jdbc.queryForObject("SELECT " + columna + " FROM reserva_outbox WHERE receta_id = ?", Integer.class, id);
    }

    private static RecetaRequestDTO dto(String paciente) {
        var request = new RecetaRequestDTO();
        request.setIdMedico(1);
        request.setIdSucursal(7);
        request.setPacienteNombre(paciente);
        var detalle = new DetalleRecetaRequestDTO();
        detalle.setIdMedicamento(9);
        detalle.setCantidad(1);
        request.setDetalles(List.of(detalle));
        return request;
    }

    @org.junit.jupiter.api.AfterEach
    void limpiarFixtures() {
        jdbc.update("""
                DELETE o FROM reserva_outbox o JOIN recetas r ON r.id=o.receta_id
                WHERE r.paciente_nombre LIKE 'EFT %'
                """);
        jdbc.queryForList("SELECT id FROM recetas WHERE paciente_nombre LIKE 'EFT %'", Integer.class)
                .forEach(recetas::eliminarReceta);
    }
}
