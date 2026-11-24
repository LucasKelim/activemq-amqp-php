<?php

declare(strict_types=1);

require_once __DIR__ . '/Amqp10Client.php';

use App\Amqp10Client;

/**
 * Produtor AMQP 1.0 para Apache ActiveMQ
 *
 * Exemplos de uso:
 *   1) Modo padrão do trabalho (Fila + Persistente + 5 mensagens com intervalo de 60s):
 *      php src/producer.php
 *
 *   2) Teste rápido (intervalo de 2s em vez de 60s):
 *      php src/producer.php --interval=2
 *
 *   3) Explorando Fan-out (Tópico Pub/Sub):
 *      php src/producer.php --mode=fanout --interval=2
 *
 *   4) Explorando Mensagens Não-Persistentes e QoS Settle Format:
 *      php src/producer.php --persistent=false --settled=true --interval=2
 */

$options = getopt('', [
    'host::',
    'port::',
    'user::',
    'pass::',
    'mode::',       // queue (padrão) ou fanout (tópico)
    'dest::',       // nome customizado da fila/tópico
    'count::',      // quantidade de mensagens (padrão: 5)
    'interval::',   // intervalo em segundos entre mensagens (padrão: 60)
    'persistent::', // true (padrão) ou false
    'settled::',    // false (unsettle/confiável - padrão) ou true (settle/não-confiável)
    'ttl::',        // TTL opcional em milissegundos
]);

$host       = (string) ($options['host'] ?? getenv('AMQP_HOST') ?: 'activemq');
$port       = (int)    ($options['port'] ?? getenv('AMQP_PORT') ?: 5672);
$user       = (string) ($options['user'] ?? 'admin');
$pass       = (string) ($options['pass'] ?? 'admin');
$mode       = strtolower((string) ($options['mode'] ?? 'queue'));
$count      = (int)    ($options['count'] ?? 5);
$interval   = (int)    ($options['interval'] ?? 60);
$persistent = filter_var($options['persistent'] ?? 'true', FILTER_VALIDATE_BOOLEAN);
$settled    = filter_var($options['settled'] ?? 'false', FILTER_VALIDATE_BOOLEAN);
$ttl        = isset($options['ttl']) ? (int) $options['ttl'] : null;

$defaultDest = ($mode === 'fanout' || $mode === 'topic')
    ? 'topic://dw2.fanout'
    : 'queue://dw2.mensagens';

$destination = (string) ($options['dest'] ?? $defaultDest);

echo "======================================================================\n";
echo " PRODUTOR AMQP 1.0 - APACHE ACTIVEMQ\n";
echo "======================================================================\n";
echo sprintf(" Broker AMQP  : %s:%d\n", $host, $port);
echo sprintf(" Modo Envio   : %s (%s)\n", strtoupper($mode), $destination);
echo sprintf(" Persistência : %s (Header.durable = %s)\n", $persistent ? 'PERSISTENTE (KahaDB)' : 'NÃO-PERSISTENTE (Memória)', $persistent ? 'true' : 'false');
echo sprintf(" QoS AMQP 1.0 : %s\n", $settled ? 'SETTLE FORMAT (Pré-confirmado)' : 'UNSETTLE FORMAT (Confiável / Aguarda ACK)');
echo sprintf(" Mensagens    : %d mensagens (Intervalo: %ds)\n", $count, $interval);
if ($ttl !== null) {
    echo sprintf(" TTL          : %d ms\n", $ttl);
}
echo "======================================================================\n\n";

$tConnStart = microtime(true);
$client = new Amqp10Client($host, $port, $user, $pass, 'producer-php-' . getmypid());
$client->connect();
$tConnMs = (microtime(true) - $tConnStart) * 1000;

echo sprintf("[%s] Conectado ao ActiveMQ via AMQP 1.0 em %.2f ms (Container ID: %s)\n\n", date('H:i:s'), $tConnMs, $client->getContainerId());

for ($i = 1; $i <= $count; $i++) {
    $timestamp = date('Y-m-d H:i:s');
    $msgId = sprintf('dw2-msg-%02d-%d', $i, time());

    $payload = json_encode([
        'numero'      => $i,
        'total'       => $count,
        'id'          => $msgId,
        'modo'        => $mode,
        'persistente' => $persistent,
        'qos'         => $settled ? 'settled' : 'unsettled',
        'enviado_em'  => $timestamp,
        'texto'       => "Mensagem #{$i} de {$count} publicada via AMQP 1.0 em PHP",
    ], JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);

    $tPubStart = microtime(true);
    $client->publish(
        destination: $destination,
        body: (string) $payload,
        persistent: $persistent,
        settled: $settled,
        ttlMs: $ttl,
        messageId: $msgId
    );
    $tPubMs = (microtime(true) - $tPubStart) * 1000;

    echo sprintf(
        "[%s] [PUBLICADA %d/%d] ID: %s | Destino: %s | Persistente: %s | Tempo Pub: %.2f ms\n",
        date('H:i:s'),
        $i,
        $count,
        $msgId,
        $destination,
        $persistent ? 'SIM' : 'NÃO',
        $tPubMs
    );
    echo "           Payload: {$payload}\n";

    if ($i < $count && $interval > 0) {
        echo sprintf("[%s] Aguardando %d segundos até a próxima publicação (mantendo heartbeat AMQP)...\n\n", date('H:i:s'), $interval);
        $client->sleepWithHeartbeat($interval);
    }
}

$client->disconnect();
echo sprintf("\n[%s] Todas as %d mensagens foram publicadas com sucesso. Conexão AMQP encerrada.\n", date('H:i:s'), $count);
