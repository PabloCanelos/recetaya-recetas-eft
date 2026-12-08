package com.recetas.controller;

import com.recetas.entity.RecetaEntity;
import com.recetas.service.RecetaService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import com.recetas.entity.EstadoReceta;
import com.recetas.dto.RecetaRequestDTO;

import java.util.List;

@RestController
@RequestMapping({"/api/v1/recetas", "/recetas"})
public class RecetaController {

    private final RecetaService recetaService;

    public RecetaController(RecetaService recetaService) {
        this.recetaService = recetaService;
    }

    @PostMapping
    public ResponseEntity<?> crearReceta(
            @RequestBody RecetaRequestDTO request) {

        try {

            RecetaEntity nuevaReceta = recetaService.crearReceta(request);

            return ResponseEntity
                    .status(201)
                    .body(nuevaReceta);

        } catch (IllegalArgumentException e) {

            return ResponseEntity
                    .badRequest()
                    .body(e.getMessage());
        }
    }

    @GetMapping
    public ResponseEntity<List<RecetaEntity>> listarRecetas() {
        return ResponseEntity.ok(recetaService.listarRecetas());
    }

    @GetMapping("/{id}")
    public ResponseEntity<RecetaEntity> buscarPorId(@PathVariable Integer id) {
        RecetaEntity receta = recetaService.buscarPorId(id);

        if (receta == null) {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.ok(receta);
    }

    @GetMapping(params = "estado")
    public ResponseEntity<List<RecetaEntity>> listarPorEstado(
            @RequestParam EstadoReceta estado) {

        return ResponseEntity.ok(recetaService.listarPorEstado(estado));
    }

    @PatchMapping("/{id}/estado")
    public ResponseEntity<?> actualizarEstado(
            @PathVariable Integer id,
            @RequestParam EstadoReceta estado) {

        try {

            RecetaEntity recetaActualizada =
                    recetaService.actualizarEstado(id, estado);

            if (recetaActualizada == null) {
                return ResponseEntity.notFound().build();
            }

            return ResponseEntity.ok(recetaActualizada);

        } catch (IllegalStateException e) {

            return ResponseEntity
                    .badRequest()
                    .body(e.getMessage());
        }
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<?> eliminarReceta(@PathVariable Integer id) {

        boolean eliminada;
        try {
            eliminada = recetaService.eliminarReceta(id);
        } catch (IllegalStateException error) {
            return ResponseEntity.status(409).body(error.getMessage());
        }

        if (!eliminada) {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.noContent().build();
    }
}
