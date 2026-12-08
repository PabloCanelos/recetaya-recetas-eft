CREATE TABLE IF NOT EXISTS reserva_outbox (
    receta_id INT NOT NULL PRIMARY KEY,
    payload TEXT NOT NULL,
    creado_en DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    proximo_intento DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    intentos INT NOT NULL DEFAULT 0,
    token_reclamo CHAR(36) NULL,
    reclamo_hasta DATETIME(6) NULL,
    enviado_en DATETIME(6) NULL,
    mensaje_sqs VARCHAR(100) NULL,
    INDEX ix_reserva_outbox_pendiente (enviado_en, proximo_intento, receta_id)
) ENGINE=InnoDB;
