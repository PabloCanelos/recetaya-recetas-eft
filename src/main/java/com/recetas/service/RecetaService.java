package com.recetas.service;

import com.recetas.dto.DetalleRecetaRequestDTO;
import com.recetas.dto.RecetaRequestDTO;
import com.recetas.dto.ReservaStockRequestDTO;
import com.recetas.entity.DetalleRecetaEntity;
import com.recetas.entity.EstadoReceta;
import com.recetas.entity.RecetaEntity;
import com.recetas.repository.RecetaRepository;
import com.recetas.repository.ReservaOutboxRepository;
import tools.jackson.databind.json.JsonMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

@Service
public class RecetaService {

    private final RecetaRepository recetaRepository;
    private final ReservaOutboxRepository outbox;
    private final JsonMapper jsonMapper;
    private final String urlColaSqs;

    public RecetaService(
            RecetaRepository recetaRepository,
            ReservaOutboxRepository outbox,
            JsonMapper jsonMapper,
            @Value("${aws.sqs.reserva-url:}") String urlColaSqs) {

        this.recetaRepository = recetaRepository;
        this.outbox = outbox;
        this.jsonMapper = jsonMapper;
        this.urlColaSqs = urlColaSqs;
    }

    private boolean transicionValida(
            EstadoReceta estadoActual,
            EstadoReceta nuevoEstado) {

        return switch (estadoActual) {
            case PENDIENTE_RESERVA ->
                    nuevoEstado == EstadoReceta.STOCK_RESERVADO
                            || nuevoEstado == EstadoReceta.RESERVA_RECHAZADA;
            case STOCK_RESERVADO ->
                    nuevoEstado == EstadoReceta.DISPENSADA;
            case RESERVA_RECHAZADA, DISPENSADA -> false;
        };
    }

    @Transactional
    public RecetaEntity crearReceta(RecetaRequestDTO request) {

        if (!urlColaSqs.isBlank() && (request.getIdSucursal() == null || request.getIdSucursal() <= 0
                || request.getDetalles() == null || request.getDetalles().size() != 1
                || request.getDetalles().getFirst() == null
                || request.getDetalles().getFirst().getIdMedicamento() == null
                || request.getDetalles().getFirst().getIdMedicamento() <= 0)) {
            throw new IllegalArgumentException("La reserva requiere sucursal y exactamente un medicamento");
        }

        RecetaEntity receta = new RecetaEntity();
        receta.setIdMedico(request.getIdMedico());
        receta.setPacienteNombre(request.getPacienteNombre());
        receta.setIdSucursal(request.getIdSucursal());
        receta.setFechaEmision(LocalDateTime.now());
        receta.setEstado(EstadoReceta.PENDIENTE_RESERVA);

        List<DetalleRecetaEntity> detalles = new ArrayList<>();

        for (DetalleRecetaRequestDTO detalleRequest : request.getDetalles()) {
            // No permitir cantidades de medicamentos iguales o menores a cero.
            if (detalleRequest.getCantidad() == null || detalleRequest.getCantidad() <= 0) {
                throw new IllegalArgumentException("La cantidad debe ser mayor a 0");
            }

            DetalleRecetaEntity detalle = new DetalleRecetaEntity();
            detalle.setReceta(receta);
            detalle.setIdMedicamento(detalleRequest.getIdMedicamento());
            detalle.setCantidad(detalleRequest.getCantidad());
            detalles.add(detalle);
        }

        receta.setDetalles(detalles);

        // Guarda la receta y obtiene el ID que se usará en el mensaje SQS.
        RecetaEntity guardada = recetaRepository.save(receta);

        // Mientras no exista una cola configurada, conservamos el flujo local.
        if (urlColaSqs != null && !urlColaSqs.isBlank()) {
            ReservaStockRequestDTO solicitud = new ReservaStockRequestDTO();
            solicitud.setIdReceta(guardada.getId());
            solicitud.setIdSucursal(guardada.getIdSucursal());
            solicitud.setMedicamentos(new ArrayList<>(request.getDetalles()));

            outbox.crear(guardada.getId(), jsonMapper.writeValueAsString(solicitud));
        }

        return guardada;
    }

    public List<RecetaEntity> listarRecetas() {
        return recetaRepository.findAll();
    }

    public RecetaEntity buscarPorId(Integer id) {
        return recetaRepository.findById(id).orElse(null);
    }

    public List<RecetaEntity> listarPorEstado(EstadoReceta estado) {
        return recetaRepository.findByEstado(estado);
    }

    public RecetaEntity actualizarEstado(Integer id, EstadoReceta nuevoEstado) {

        RecetaEntity receta = recetaRepository.findById(id).orElse(null);

        if (receta == null) {
            return null;
        }

        EstadoReceta estadoActual = receta.getEstado();

        if (!transicionValida(estadoActual, nuevoEstado)) {
            throw new IllegalStateException(
                    "No se puede cambiar el estado de "
                            + estadoActual + " a " + nuevoEstado
            );
        }

        receta.setEstado(nuevoEstado);
        return recetaRepository.save(receta);
    }

    @Transactional
    public boolean eliminarReceta(Integer id) {
        RecetaEntity receta = recetaRepository.findById(id).orElse(null);
        if (receta == null) {
            return false;
        }
        if (!urlColaSqs.isBlank() && EstadoReceta.PENDIENTE_RESERVA.equals(receta.getEstado()) && outbox.existe(id)) {
            throw new IllegalStateException("La receta aún tiene una solicitud de reserva pendiente");
        }
        recetaRepository.deleteById(id);
        return true;
    }

}
