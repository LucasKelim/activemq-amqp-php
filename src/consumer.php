<?php

declare(strict_types=1);

require_once __DIR__ . '/Amqp10Client.php';

use App\Amqp10Client;

/**
 * Consumidor AMQP 1.0 para Apache ActiveMQ (Cada instância lê exatamente UMA mensagem e encerra)
 *
 * Exemplos de uso:
 *   1) Ler 1 mensagem da fila (Instância #1):
 *      php src/consumer.php --instance=1
 *
 *   2) Ler 1 mensagem do tópico Fan-out (Instância #1):
 *      php src/consumer.php --instance=1 --mode=fanout
 */

$options = getopt('', [
    'host::',
    'port::',
    'user::',
    'pass::',
    'instance::', // identificador da instância (1 a 5)
    'mode::',     // queue (padrão) ou fanout (tópico)
    'dest::',     // nome customizado da fila/tópico
    'timeout::',  // tempo máximo de espera em segundos (padrão: 360)
]);

$host     = (string) ($options['host'] ?? getenv('AMQP_HOST') ?: 'activemq');
$port     = (int)    ($options['port'] ?? getenv('AMQP_PORT') ?: 5672);
$user     = (string) ($options['user'] ?? 'admin');
$pass     = (string) ($options['pass'] ?? 'admin');
$instance = (string) ($options['instance'] ?? '1');
$mode     = strtolower((string) ($options['mode'] ?? 'queue'));
$timeout  = (int)    ($options['timeout'] ?? 360);

$defaultDest = ($mode === 'fanout' || $mode === 'topic')
    ? 'topic://dw2.fanout'
    : 'queue://dw2.mensagens';

$destination = (string) ($options['dest'] ?? $defaultDest);

$containerId = sprintf('consumer-instancia-%s-pid-%d', $instance, getmypid());

echo sprintf(
    "[%s] [INSTÂNCIA #%s] Iniciando consumidor AMQP 1.0 | Modo: %s (%s)\n",
    date('H:i:s'),
    $instance,
    strtoupper($mode),
    $destination
);

$tConnStart = microtime(true);
$client = new Amqp10Client($host, $port, $user, $pass, $containerId);
$client->connect();
$tConnMs = (microtime(true) - $tConnStart) * 1000;

echo sprintf(
    "[%s] [INSTÂNCIA #%s] Conectado ao ActiveMQ em %.2f ms. Aguardando 1 mensagem (link-credit=1)...\n",
    date('H:i:s'),
    $instance,
    $tConnMs
);

$message = $client->consumeOne($destination, $timeout);

echo sprintf(
    "[%s] [INSTÂNCIA #%s] >>> MENSAGEM RECEBIDA! <<<\n" .
    "           Message ID  : %s\n" .
    "           Persistente : %s\n" .
    "           Conteúdo    : %s\n",
    date('H:i:s'),
    $instance,
    $message['messageId'] !== '' ? $message['messageId'] : '(sem id)',
    $message['persistent'] ? 'SIM (Durable)' : 'NÃO (Non-Durable)',
    $message['body']
);

$client->disconnect();

echo sprintf(
    "[%s] [INSTÂNCIA #%s] Leitura única concluída (ACK enviado). Encerrando instância.\n",
    date('H:i:s'),
    $instance
);
