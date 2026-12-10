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

// Cores ANSI para saída legível no terminal
$cReset   = "\033[0m";
$cBold    = "\033[1m";
$cDim     = "\033[2m";
$cGreen   = "\033[32m";
$cYellow  = "\033[33m";
$cMagenta = "\033[35m";
$cCyan    = "\033[36m";

/**
 * Escreve um bloco no STDOUT de forma atômica (com lock de arquivo),
 * evitando que instâncias concorrentes intercalem linhas no terminal.
 */
$writeAtomic = static function (string $text): void {
    $lockPath = dirname(__DIR__) . '/.stdout.lock';
    $fp = @fopen($lockPath, 'c');
    if ($fp !== false) {
        flock($fp, LOCK_EX);
        fwrite(STDOUT, $text);
        fflush(STDOUT);
        usleep(15000);
        flock($fp, LOCK_UN);
        fclose($fp);
        return;
    }
    fwrite(STDOUT, $text);
    fflush(STDOUT);
};

$containerId = sprintf('consumer-instancia-%s-pid-%d', $instance, getmypid());

$tConnStart = microtime(true);
$client = new Amqp10Client($host, $port, $user, $pass, $containerId);
$client->connect();
$tConnMs = (microtime(true) - $tConnStart) * 1000;

$writeAtomic(sprintf(
    "{$cDim}[%s]{$cReset} {$cCyan}● [INSTÂNCIA #%s]{$cReset} Conectada em {$cYellow}%.2f ms{$cReset} (%s | link-credit=1)\n",
    date('H:i:s'),
    $instance,
    $tConnMs,
    $destination
));

$message = $client->consumeOne($destination, $timeout);
$client->disconnect();

$decoded = json_decode($message['body'], true);
$displayText = is_array($decoded) && isset($decoded['texto'])
    ? (string) $decoded['texto']
    : $message['body'];

$msgId = $message['messageId'] !== '' ? $message['messageId'] : '(sem id)';
$durableTag = $message['persistent'] ? "{$cGreen}SIM (Durable){$cReset}" : "{$cYellow}NÃO (Volátil){$cReset}";

$block = sprintf(
    "\n{$cDim}[%s]{$cReset} {$cGreen}{$cBold}✔ [INSTÂNCIA #%s] MENSAGEM RECEBIDA (ACK enviado){$cReset}\n" .
    "           ID     : {$cMagenta}%s{$cReset} | Durable: %s\n" .
    "           Texto  : \"%s\"\n",
    date('H:i:s'),
    $instance,
    $msgId,
    $durableTag,
    $displayText
);

$writeAtomic($block);
