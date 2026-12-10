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

// Cores ANSI para saída legível no terminal
$cReset   = "\033[0m";
$cBold    = "\033[1m";
$cDim     = "\033[2m";
$cGreen   = "\033[32m";
$cYellow  = "\033[33m";
$cBlue    = "\033[34m";
$cMagenta = "\033[35m";
$cCyan    = "\033[36m";

$boxLine = str_repeat('─', 68);
$persistLabel = $persistent
    ? "{$cGreen}PERSISTENTE{$cReset} (KahaDB / durable=true)"
    : "{$cYellow}VOLÁTIL{$cReset} (Memória RAM / durable=false)";
$qosLabel = $settled
    ? "{$cYellow}SETTLE{$cReset} (Pré-confirmado)"
    : "{$cGreen}UNSETTLE{$cReset} (Confiável / Aguarda ACK)";

echo "{$cCyan}┌{$boxLine}┐{$cReset}\n";
echo "{$cCyan}│{$cReset} {$cBold}PRODUTOR AMQP 1.0 — APACHE ACTIVEMQ CLASSIC{$cReset}\n";
echo "{$cCyan}├{$boxLine}┤{$cReset}\n";
echo sprintf("{$cCyan}│{$cReset}  Broker       : {$cBold}%s:%d{$cReset}\n", $host, $port);
echo sprintf("{$cCyan}│{$cReset}  Modo / Dest. : {$cMagenta}%s{$cReset} (%s)\n", strtoupper($mode), $destination);
echo sprintf("{$cCyan}│{$cReset}  Persistência : %s\n", $persistLabel);
echo sprintf("{$cCyan}│{$cReset}  QoS AMQP 1.0 : %s\n", $qosLabel);
echo sprintf("{$cCyan}│{$cReset}  Mensagens    : {$cBold}%d{$cReset} (Intervalo: %ds)%s\n", $count, $interval, $ttl !== null ? " | TTL: {$ttl} ms" : '');
echo "{$cCyan}└{$boxLine}┘{$cReset}\n\n";

$tConnStart = microtime(true);
$client = new Amqp10Client($host, $port, $user, $pass, 'producer-php-' . getmypid());
$client->connect();
$tConnMs = (microtime(true) - $tConnStart) * 1000;

echo sprintf(
    "{$cDim}[%s]{$cReset} {$cGreen}✔{$cReset} Conectado ao ActiveMQ via AMQP 1.0 em {$cBold}%.2f ms{$cReset}\n\n",
    date('H:i:s'),
    $tConnMs
);

for ($i = 1; $i <= $count; $i++) {
    $timestamp = date('Y-m-d H:i:s');
    $msgId = sprintf('dw2-msg-%02d-%d', $i, time());
    $texto = "Mensagem #{$i} de {$count} publicada via AMQP 1.0 em PHP";

    $payload = json_encode([
        'numero'      => $i,
        'total'       => $count,
        'id'          => $msgId,
        'modo'        => $mode,
        'persistente' => $persistent,
        'qos'         => $settled ? 'settled' : 'unsettled',
        'enviado_em'  => $timestamp,
        'texto'       => $texto,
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

    $durableTag = $persistent ? "{$cGreen}SIM{$cReset}" : "{$cYellow}NÃO{$cReset}";

    echo sprintf(
        "{$cDim}[%s]{$cReset} {$cGreen}{$cBold}➜ PUBLICADA [%d/%d]{$cReset}  ID: {$cMagenta}%s{$cReset}\n",
        date('H:i:s'),
        $i,
        $count,
        $msgId
    );
    echo sprintf(
        "           Destino: {$cCyan}%s{$cReset} | Durable: %s | {$cYellow}%.2f ms{$cReset}\n",
        $destination,
        $durableTag,
        $tPubMs
    );
    echo "           Texto  : \"{$texto}\"\n";

    if ($i < $count && $interval > 0) {
        echo sprintf(
            "{$cDim}[%s]{$cReset} {$cYellow}♥ Aguardando %ds (heartbeat AMQP 1.0 ativo a cada 10s)...{$cReset}\n\n",
            date('H:i:s'),
            $interval
        );
        $client->sleepWithHeartbeat($interval);
    }
}

$client->disconnect();
echo sprintf(
    "\n{$cDim}[%s]{$cReset} {$cGreen}{$cBold}✔ Concluído: %d/%d mensagens publicadas. Conexão encerrada.{$cReset}\n",
    date('H:i:s'),
    $count,
    $count
);
