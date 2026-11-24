<?php

declare(strict_types=1);

namespace App;

use RuntimeException;

/**
 * Cliente nativo para o protocolo OASIS AMQP 1.0 (ISO/IEC 19464) sobre TCP (porta 5672).
 *
 * Implementa o ciclo de vida completo exigido pelo Apache ActiveMQ:
 * 1. Negociação SASL PLAIN (AMQP\x03\x01\x00\x00)
 * 2. Handshake AMQP 1.0 (AMQP\x00\x01\x00\x00) + Performatives: Open e Begin
 * 3. Abertura de Link (Attach) para Fila (queue://) ou Tópico Fan-out (topic://)
 * 4. Controle de fluxo (Flow), envio/recebimento (Transfer) e confirmação (Disposition Accepted)
 * 5. Encerramento limpo (Detach, End, Close)
 */
class Amqp10Client
{
    private const PROTO_SASL = "AMQP\x03\x01\x00\x00";
    private const PROTO_AMQP = "AMQP\x00\x01\x00\x00";

    private const FRAME_AMQP = 0x00;
    private const FRAME_SASL = 0x01;

    // Descritores AMQP 1.0 (Performatives)
    private const DESC_OPEN        = 0x10;
    private const DESC_BEGIN       = 0x11;
    private const DESC_ATTACH      = 0x12;
    private const DESC_FLOW        = 0x13;
    private const DESC_TRANSFER    = 0x14;
    private const DESC_DISPOSITION = 0x15;
    private const DESC_DETACH      = 0x16;
    private const DESC_END         = 0x17;
    private const DESC_CLOSE       = 0x18;

    // Descritores de Link e Estado
    private const DESC_ACCEPTED = 0x24;
    private const DESC_SOURCE   = 0x28;
    private const DESC_TARGET   = 0x29;

    // Descritores SASL
    private const DESC_SASL_MECHANISMS = 0x40;
    private const DESC_SASL_INIT       = 0x41;
    private const DESC_SASL_OUTCOME    = 0x44;

    // Descritores de Seções da Mensagem AMQP 1.0
    private const DESC_MSG_HEADER     = 0x70;
    private const DESC_MSG_PROPERTIES = 0x73;
    private const DESC_MSG_AMQP_VALUE = 0x77;

    /** @var resource|null */
    private $socket = null;
    private string $host;
    private int $port;
    private string $username;
    private string $password;
    private string $containerId;
    private int $nextDeliveryId = 1;

    public function __construct(
        string $host = 'activemq',
        int $port = 5672,
        string $username = 'admin',
        string $password = 'admin',
        ?string $containerId = null
    ) {
        $this->host = $host;
        $this->port = $port;
        $this->username = $username;
        $this->password = $password;
        $this->containerId = $containerId ?? ('php-amqp10-' . getmypid() . '-' . bin2hex(random_bytes(2)));
    }

    /**
     * Conecta ao broker ActiveMQ via TCP, autentica via SASL PLAIN e inicia Conexão e Sessão AMQP 1.0.
     */
    public function connect(int $timeoutSeconds = 10): void
    {
        $errno = 0;
        $errstr = '';
        $socket = @stream_socket_client(
            "tcp://{$this->host}:{$this->port}",
            $errno,
            $errstr,
            $timeoutSeconds
        );

        if ($socket === false) {
            throw new RuntimeException("Falha ao conectar em {$this->host}:{$this->port} ({$errno}): {$errstr}");
        }

        stream_set_timeout($socket, 120);
        $this->socket = $socket;

        // 1. Handshake SASL PLAIN
        $this->writeRaw(self::PROTO_SASL);
        $saslHeader = $this->readExact(8);
        if ($saslHeader !== self::PROTO_SASL) {
            throw new RuntimeException('Cabeçalho SASL inválido retornado pelo broker.');
        }

        // Lê frame SASL Mechanisms do servidor
        $frame = $this->readFrame();
        if ($frame['descriptor'] !== self::DESC_SASL_MECHANISMS) {
            throw new RuntimeException('Esperado SASL Mechanisms do broker.');
        }

        // Envia SASL Init com mecanismo PLAIN (\0user\0pass)
        $authPayload = "\x00" . $this->username . "\x00" . $this->password;
        $saslInit = $this->encodeDescribedList(self::DESC_SASL_INIT, [
            $this->encodeSymbol('PLAIN'),
            $this->encodeBinary($authPayload),
            $this->encodeNull(),
        ]);
        $this->sendFrame(self::FRAME_SASL, 0, $saslInit);

        // Lê SASL Outcome
        $outcome = $this->readFrame();
        if ($outcome['descriptor'] !== self::DESC_SASL_OUTCOME) {
            throw new RuntimeException('Autenticação SASL falhou no broker ActiveMQ.');
        }

        // 2. Handshake AMQP 1.0
        $this->writeRaw(self::PROTO_AMQP);
        $amqpHeader = $this->readExact(8);
        if ($amqpHeader !== self::PROTO_AMQP) {
            throw new RuntimeException('Cabeçalho AMQP 1.0 inválido retornado pelo broker.');
        }

        // Envia performative OPEN
        $open = $this->encodeDescribedList(self::DESC_OPEN, [
            $this->encodeString($this->containerId),
            $this->encodeString($this->host),
            $this->encodeUInt(65536),  // max-frame-size
            $this->encodeUShort(255),  // channel-max
            $this->encodeUInt(600000), // idle-time-out (10 minutos)
        ]);
        $this->sendFrame(self::FRAME_AMQP, 0, $open);

        // Lê OPEN do servidor
        $this->waitForDescriptor(self::DESC_OPEN);

        // Envia performative BEGIN (inicia sessão no canal 0)
        $begin = $this->encodeDescribedList(self::DESC_BEGIN, [
            $this->encodeNull(),       // remote-channel
            $this->encodeUInt(1),      // next-outgoing-id
            $this->encodeUInt(2048),   // incoming-window
            $this->encodeUInt(2048),   // outgoing-window
        ]);
        $this->sendFrame(self::FRAME_AMQP, 0, $begin);

        // Lê BEGIN do servidor
        $this->waitForDescriptor(self::DESC_BEGIN);
    }

    /**
     * Publica uma mensagem AMQP 1.0 em uma Fila (queue://...) ou Tópico Fan-out (topic://...).
     *
     * @param string   $destination Endereço de destino (ex: "queue://dw2.fila" ou "topic://dw2.fanout")
     * @param string   $body        Conteúdo da mensagem
     * @param bool     $persistent  Se true, define Header.durable = true (mensagem persistente no KahaDB)
     * @param bool     $settled     Se false (unsettle format), aguarda confirmação (Disposition Accepted) do broker
     * @param int|null $ttlMs       Time-To-Live opcional em milissegundos
     * @param string   $messageId   Identificador único da mensagem
     */
    public function publish(
        string $destination,
        string $body,
        bool $persistent = true,
        bool $settled = false,
        ?int $ttlMs = null,
        string $messageId = ''
    ): void {
        $isTopic = str_starts_with($destination, 'topic://');
        $capability = $isTopic ? 'topic' : 'queue';

        // Target com endereço e capability (queue ou topic) para o ActiveMQ
        $target = $this->encodeDescribedList(self::DESC_TARGET, [
            $this->encodeString($destination), // address
            $this->encodeUInt(0),              // durable: none
            $this->encodeSymbol('session-end'),// expiry-policy
            $this->encodeUInt(0),              // timeout
            $this->encodeBool(false),          // dynamic
            $this->encodeNull(),               // dynamic-node-properties
            $this->encodeSymbol($capability),  // capabilities
        ]);

        $source = $this->encodeDescribedList(self::DESC_SOURCE, []);

        // Envia ATTACH como Sender (role = false)
        $linkName = 'sender-' . bin2hex(random_bytes(3));
        $attach = $this->encodeDescribedList(self::DESC_ATTACH, [
            $this->encodeString($linkName), // name
            $this->encodeUInt(0),           // handle 0
            $this->encodeBool(false),       // role = false (sender)
            $this->encodeUByte(2),          // snd-settle-mode = mixed
            $this->encodeUByte(0),          // rcv-settle-mode = first
            $source,                        // source
            $target,                        // target
            $this->encodeNull(),            // unsettled
            $this->encodeBool(false),       // incomplete-unsettled
            $this->encodeUInt(0),           // initial-delivery-count = 0
        ]);
        $this->sendFrame(self::FRAME_AMQP, 0, $attach);

        // Aguarda ATTACH e FLOW (crédito de envio) do broker
        $this->waitForDescriptor(self::DESC_FLOW);

        // Monta as seções da mensagem AMQP 1.0:
        // 1. Header (durable, priority, ttl)
        $headerFields = [
            $this->encodeBool($persistent), // durable (Persistente vs Não-persistente)
            $this->encodeUByte(4),          // priority padrão = 4
        ];
        if ($ttlMs !== null && $ttlMs > 0) {
            $headerFields[] = $this->encodeUInt($ttlMs); // ttl em ms
        }
        $msgHeader = $this->encodeDescribedList(self::DESC_MSG_HEADER, $headerFields);

        // 2. Properties (message-id, to, subject)
        $msgId = $messageId !== '' ? $messageId : ('msg-' . $this->nextDeliveryId . '-' . time());
        $msgProperties = $this->encodeDescribedList(self::DESC_MSG_PROPERTIES, [
            $this->encodeString($msgId),       // message-id
            $this->encodeNull(),               // user-id
            $this->encodeString($destination), // to
            $this->encodeString($isTopic ? 'fanout' : 'queue'), // subject
        ]);

        // 3. AmqpValue (corpo da mensagem)
        $msgBody = "\x00\x53" . chr(self::DESC_MSG_AMQP_VALUE) . $this->encodeString($body);

        $messagePayload = $msgHeader . $msgProperties . $msgBody;

        // Monta performative TRANSFER
        $deliveryId = $this->nextDeliveryId++;
        $transfer = $this->encodeDescribedList(self::DESC_TRANSFER, [
            $this->encodeUInt(0),                       // handle = 0
            $this->encodeUInt($deliveryId),             // delivery-id
            $this->encodeBinary(pack('N', $deliveryId)),// delivery-tag
            $this->encodeUInt(0),                       // message-format = 0
            $this->encodeBool($settled),                // settled (true = settle format, false = unsettle format)
            $this->encodeBool(false),                   // more = false
        ]);

        $this->sendFrame(self::FRAME_AMQP, 0, $transfer . $messagePayload);

        // Se unsettle format (confiável), aguarda DISPOSITION do broker confirmando o recebimento
        if (!$settled) {
            $this->waitForDescriptor(self::DESC_DISPOSITION);
        }

        // Encerra o link de envio (DETACH)
        $detach = $this->encodeDescribedList(self::DESC_DETACH, [
            $this->encodeUInt(0),    // handle = 0
            $this->encodeBool(true), // closed = true
        ]);
        $this->sendFrame(self::FRAME_AMQP, 0, $detach);
        $this->waitForDescriptor(self::DESC_DETACH);
    }

    /**
     * Registra um consumidor AMQP 1.0 e lê exatamente UMA mensagem da Fila ou Tópico.
     *
     * @param string $destination Endereço (ex: "queue://dw2.fila" ou "topic://dw2.fanout")
     * @param int    $waitTimeout Tempo máximo de espera em segundos (padrão: 360s para cobrir os 5 min)
     * @return array{body: string, persistent: bool, messageId: string, deliveryId: int}
     */
    public function consumeOne(string $destination, int $waitTimeout = 360): array
    {
        if ($this->socket === null) {
            throw new RuntimeException('Cliente não está conectado.');
        }
        stream_set_timeout($this->socket, $waitTimeout);

        $isTopic = str_starts_with($destination, 'topic://');
        $capability = $isTopic ? 'topic' : 'queue';

        $source = $this->encodeDescribedList(self::DESC_SOURCE, [
            $this->encodeString($destination), // address
            $this->encodeUInt(0),              // durable
            $this->encodeSymbol('session-end'),// expiry-policy
            $this->encodeUInt(0),              // timeout
            $this->encodeBool(false),          // dynamic
            $this->encodeNull(),               // dynamic-node-properties
            $this->encodeNull(),               // distribution-mode
            $this->encodeNull(),               // filter
            $this->encodeNull(),               // default-outcome
            $this->encodeNull(),               // outcomes
            $this->encodeSymbol($capability),  // capabilities
        ]);

        $target = $this->encodeDescribedList(self::DESC_TARGET, []);

        // Envia ATTACH como Receiver (role = true)
        $linkName = 'receiver-' . $this->containerId;
        $attach = $this->encodeDescribedList(self::DESC_ATTACH, [
            $this->encodeString($linkName), // name
            $this->encodeUInt(0),           // handle = 0
            $this->encodeBool(true),        // role = true (receiver)
            $this->encodeUByte(2),          // snd-settle-mode = mixed
            $this->encodeUByte(0),          // rcv-settle-mode = first
            $source,                        // source
            $target,                        // target
        ]);
        $this->sendFrame(self::FRAME_AMQP, 0, $attach);

        // Aguarda confirmação de ATTACH do broker
        $this->waitForDescriptor(self::DESC_ATTACH);

        // Envia FLOW concedendo exatamente 1 crédito de mensagem (cada instância lê apenas 1 vez!)
        $flow = $this->encodeDescribedList(self::DESC_FLOW, [
            $this->encodeUInt(1),    // next-incoming-id
            $this->encodeUInt(2048), // incoming-window
            $this->encodeUInt(1),    // next-outgoing-id
            $this->encodeUInt(2048), // outgoing-window
            $this->encodeUInt(0),    // handle = 0
            $this->encodeUInt(0),    // delivery-count = 0
            $this->encodeUInt(1),    // link-credit = 1 (Lê exatamente uma mensagem)
        ]);
        $this->sendFrame(self::FRAME_AMQP, 0, $flow);

        // Aguarda frame TRANSFER com a mensagem
        $transferFrame = $this->waitForDescriptor(self::DESC_TRANSFER);
        $decoded = $this->decodeTransferPayload($transferFrame['raw']);

        // Envia DISPOSITION (Accepted + Settled = true) confirmando a leitura ao ActiveMQ
        $acceptedOutcome = $this->encodeDescribedList(self::DESC_ACCEPTED, []);
        $disposition = $this->encodeDescribedList(self::DESC_DISPOSITION, [
            $this->encodeBool(true),                 // role = true (receiver)
            $this->encodeUInt($decoded['deliveryId']),// first
            $this->encodeUInt($decoded['deliveryId']),// last
            $this->encodeBool(true),                 // settled = true
            $acceptedOutcome,                        // state = Accepted
        ]);
        $this->sendFrame(self::FRAME_AMQP, 0, $disposition);

        // Encerra o link (DETACH)
        $detach = $this->encodeDescribedList(self::DESC_DETACH, [
            $this->encodeUInt(0),
            $this->encodeBool(true),
        ]);
        $this->sendFrame(self::FRAME_AMQP, 0, $detach);
        $this->waitForDescriptor(self::DESC_DETACH);

        return $decoded;
    }

    /**
     * Encerra a sessão (END) e a conexão AMQP 1.0 (CLOSE).
     */
    public function disconnect(): void
    {
        if ($this->socket === null) {
            return;
        }

        try {
            $end = $this->encodeDescribedList(self::DESC_END, []);
            $this->sendFrame(self::FRAME_AMQP, 0, $end);

            $close = $this->encodeDescribedList(self::DESC_CLOSE, []);
            $this->sendFrame(self::FRAME_AMQP, 0, $close);
        } catch (\Throwable) {
            // Ignora erros caso o socket já tenha sido fechado
        } finally {
            @fclose($this->socket);
            $this->socket = null;
        }
    }

    /**
     * Envia um frame vazio (AMQP 1.0 Heartbeat) para impedir que o ActiveMQ encerre
     * a conexão por inatividade (local-idle-timeout padrão de 30s).
     */
    public function sendHeartbeat(): void
    {
        if ($this->socket !== null) {
            $this->sendFrame(self::FRAME_AMQP, 0, '');
        }
    }

    /**
     * Aguarda a quantidade de segundos informada enviando heartbeats AMQP 1.0 a cada 10s.
     */
    public function sleepWithHeartbeat(int $seconds): void
    {
        $endTime = microtime(true) + $seconds;
        while (true) {
            $remaining = $endTime - microtime(true);
            if ($remaining <= 0) {
                break;
            }

            $waitSec = (int) min(10, floor($remaining));
            $waitUsec = (int) (($remaining - floor($remaining)) * 1_000_000);
            if ($waitSec >= 10) {
                $waitUsec = 0;
            }

            if ($this->socket !== null) {
                $read = [$this->socket];
                $write = null;
                $except = null;
                $changed = @stream_select($read, $write, $except, $waitSec, $waitUsec);

                if ($changed > 0) {
                    // Consome eventual frame vazio (heartbeat) enviado pelo broker
                    $header = $this->readExact(8);
                    $unpacked = unpack('Nsize/Cdoff/Ctype/nchannel', $header);
                    $bodyLen = (int) $unpacked['size'] - ((int) $unpacked['doff'] * 4);
                    if ($bodyLen > 0) {
                        $this->readExact($bodyLen);
                    }
                }

                // Envia heartbeat proativo ao broker para renovar o idle-timeout
                $this->sendHeartbeat();
            } else {
                usleep((int) (min(10, $remaining) * 1_000_000));
            }
        }
    }

    public function getContainerId(): string
    {
        return $this->containerId;
    }

    // =========================================================================
    // Métodos internos de codificação/decodificação de Frames AMQP 1.0
    // =========================================================================

    private function sendFrame(int $type, int $channel, string $body): void
    {
        $size = 8 + strlen($body);
        $header = pack('NCCn', $size, 2, $type, $channel);
        $this->writeRaw($header . $body);
    }

    /**
     * @return array{type: int, channel: int, descriptor: int|null, raw: string}
     */
    private function readFrame(int $maxWaitSeconds = 360): array
    {
        $deadline = microtime(true) + $maxWaitSeconds;

        while (true) {
            if ($this->socket === null) {
                throw new RuntimeException('Socket fechado.');
            }

            $remaining = $deadline - microtime(true);
            if ($remaining <= 0) {
                throw new RuntimeException('Timeout aguardando dados do broker ActiveMQ via AMQP.');
            }

            // Aguarda no máximo 10s por vez; se não chegar nada, envia heartbeat AMQP 1.0
            $read = [$this->socket];
            $write = null;
            $except = null;
            $changed = @stream_select($read, $write, $except, (int) min(10, ceil($remaining)), 0);

            if ($changed === false) {
                throw new RuntimeException('Erro ao aguardar leitura no socket AMQP.');
            }

            if ($changed === 0) {
                $this->sendHeartbeat();
                continue;
            }

            $header = $this->readExact(8);
            $unpacked = unpack('Nsize/Cdoff/Ctype/nchannel', $header);
            $size = (int) $unpacked['size'];
            $doff = (int) $unpacked['doff'];
            $type = (int) $unpacked['type'];
            $channel = (int) $unpacked['channel'];

            $extHeaderLen = ($doff * 4) - 8;
            if ($extHeaderLen > 0) {
                $this->readExact($extHeaderLen);
            }

            $bodyLen = $size - ($doff * 4);
            if ($bodyLen <= 0) {
                // Empty frame (heartbeat AMQP 1.0) -> responde com empty frame e continua aguardando
                $this->sendHeartbeat();
                continue;
            }

            $raw = $this->readExact($bodyLen);
            $descriptor = null;
            if (strlen($raw) >= 3 && ord($raw[0]) === 0x00 && ord($raw[1]) === 0x53) {
                $descriptor = ord($raw[2]);
            }

            return [
                'type'       => $type,
                'channel'    => $channel,
                'descriptor' => $descriptor,
                'raw'        => $raw,
            ];
        }
    }

    /**
     * @return array{type: int, channel: int, descriptor: int|null, raw: string}
     */
    private function waitForDescriptor(int $expectedDescriptor): array
    {
        while (true) {
            $frame = $this->readFrame();
            if ($frame['descriptor'] === self::DESC_CLOSE) {
                throw new RuntimeException('O broker ActiveMQ fechou a conexão AMQP inesperadamente: ' . bin2hex($frame['raw']));
            }
            if ($frame['descriptor'] === $expectedDescriptor) {
                return $frame;
            }
        }
    }

    /**
     * Extrai delivery-id, flag de persistência (Header.durable), message-id e corpo do frame TRANSFER.
     *
     * @return array{body: string, persistent: bool, messageId: string, deliveryId: int}
     */
    private function decodeTransferPayload(string $raw): array
    {
        $offset = 3; // Pula \x00\x53\x14 (Descritor TRANSFER)
        $transferFields = $this->decodeList($raw, $offset);
        $deliveryId = isset($transferFields[1]) && is_int($transferFields[1]) ? $transferFields[1] : 0;

        $persistent = false;
        $messageId = '';
        $body = '';

        $len = strlen($raw);
        while ($offset < $len) {
            if (ord($raw[$offset]) !== 0x00 || ord($raw[$offset + 1]) !== 0x53) {
                break;
            }
            $sectionDesc = ord($raw[$offset + 2]);
            $offset += 3;

            if ($sectionDesc === self::DESC_MSG_HEADER) {
                $headerFields = $this->decodeList($raw, $offset);
                $persistent = !empty($headerFields[0]);
            } elseif ($sectionDesc === self::DESC_MSG_PROPERTIES) {
                $propFields = $this->decodeList($raw, $offset);
                $messageId = isset($propFields[0]) ? (string) $propFields[0] : '';
            } elseif ($sectionDesc === self::DESC_MSG_AMQP_VALUE) {
                $val = $this->decodeValue($raw, $offset);
                $body = is_string($val) ? $val : json_encode($val);
            } else {
                // Pula outra seção descrita (ex: delivery-annotations, message-annotations, application-properties)
                $this->decodeValue($raw, $offset);
            }
        }

        return [
            'body'       => $body,
            'persistent' => $persistent,
            'messageId'  => $messageId,
            'deliveryId' => $deliveryId,
        ];
    }

    /**
     * @return array<int, mixed>
     */
    private function decodeList(string $raw, int &$offset): array
    {
        $ctor = ord($raw[$offset++]);
        if ($ctor === 0x45) { // list0 (vazia)
            return [];
        }
        if ($ctor === 0xc0) { // list8
            $size = ord($raw[$offset++]);
            $count = ord($raw[$offset++]);
            $end = $offset + $size - 1;
        } elseif ($ctor === 0xd0) { // list32
            $size = unpack('N', substr($raw, $offset, 4))[1];
            $offset += 4;
            $count = unpack('N', substr($raw, $offset, 4))[1];
            $offset += 4;
            $end = $offset + $size - 4;
        } else {
            return [];
        }

        $items = [];
        for ($i = 0; $i < $count && $offset < $end; $i++) {
            $items[] = $this->decodeValue($raw, $offset);
        }
        $offset = $end;
        return $items;
    }

    private function decodeValue(string $raw, int &$offset): mixed
    {
        $ctor = ord($raw[$offset++]);
        switch ($ctor) {
            case 0x40: // null
                return null;
            case 0x41: // boolean true
                return true;
            case 0x42: // boolean false
                return false;
            case 0x56: // boolean (1 byte)
                return ord($raw[$offset++]) !== 0;
            case 0x43: // uint0
            case 0x44: // ulong0
                return 0;
            case 0x50: // ubyte
            case 0x52: // smalluint
            case 0x53: // smallulong
                return ord($raw[$offset++]);
            case 0x60: // ushort
                $v = unpack('n', substr($raw, $offset, 2))[1];
                $offset += 2;
                return $v;
            case 0x70: // uint
                $v = unpack('N', substr($raw, $offset, 4))[1];
                $offset += 4;
                return $v;
            case 0x80: // ulong
                $v = unpack('J', substr($raw, $offset, 8))[1];
                $offset += 8;
                return $v;
            case 0xa0: // vbin8
            case 0xa1: // str8-utf8
            case 0xa3: // sym8
                $len = ord($raw[$offset++]);
                $s = substr($raw, $offset, $len);
                $offset += $len;
                return $s;
            case 0xb0: // vbin32
            case 0xb1: // str32-utf8
            case 0xb3: // sym32
                $len = unpack('N', substr($raw, $offset, 4))[1];
                $offset += 4;
                $s = substr($raw, $offset, $len);
                $offset += $len;
                return $s;
            case 0x45: // list0
                return [];
            case 0xc0: // list8
            case 0xc1: // map8
                $size = ord($raw[$offset++]);
                $offset += $size;
                return null;
            case 0xd0: // list32
            case 0xd1: // map32
                $size = unpack('N', substr($raw, $offset, 4))[1];
                $offset += 4 + $size;
                return null;
            default:
                return null;
        }
    }

    /**
     * @param array<int, string> $encodedFields
     */
    private function encodeDescribedList(int $descriptor, array $encodedFields): string
    {
        $desc = "\x00\x53" . chr($descriptor);
        $count = count($encodedFields);
        if ($count === 0) {
            return $desc . "\x45"; // list0
        }

        $payload = implode('', $encodedFields);
        $size = strlen($payload);
        if ($size + 1 < 256 && $count < 256) {
            return $desc . "\xc0" . chr($size + 1) . chr($count) . $payload;
        }

        return $desc . "\xd0" . pack('NN', $size + 4, $count) . $payload;
    }

    private function encodeNull(): string
    {
        return "\x40";
    }

    private function encodeBool(bool $val): string
    {
        return $val ? "\x41" : "\x42";
    }

    private function encodeUByte(int $val): string
    {
        return "\x50" . chr($val & 0xFF);
    }

    private function encodeUShort(int $val): string
    {
        return "\x60" . pack('n', $val);
    }

    private function encodeUInt(int $val): string
    {
        if ($val === 0) {
            return "\x43"; // uint0
        }
        if ($val < 256) {
            return "\x52" . chr($val); // smalluint
        }
        return "\x70" . pack('N', $val);
    }

    private function encodeString(string $val): string
    {
        $len = strlen($val);
        if ($len < 256) {
            return "\xa1" . chr($len) . $val;
        }
        return "\xb1" . pack('N', $len) . $val;
    }

    private function encodeSymbol(string $val): string
    {
        $len = strlen($val);
        if ($len < 256) {
            return "\xa3" . chr($len) . $val;
        }
        return "\xb3" . pack('N', $len) . $val;
    }

    private function encodeBinary(string $val): string
    {
        $len = strlen($val);
        if ($len < 256) {
            return "\xa0" . chr($len) . $val;
        }
        return "\xb0" . pack('N', $len) . $val;
    }

    private function writeRaw(string $data): void
    {
        if ($this->socket === null) {
            throw new RuntimeException('Socket fechado.');
        }
        $total = strlen($data);
        $written = 0;
        while ($written < $total) {
            $n = @fwrite($this->socket, substr($data, $written));
            if ($n === false || $n === 0) {
                throw new RuntimeException('Erro ao escrever no socket AMQP.');
            }
            $written += $n;
        }
    }

    private function readExact(int $length): string
    {
        if ($this->socket === null) {
            throw new RuntimeException('Socket fechado.');
        }
        $buffer = '';
        while (strlen($buffer) < $length) {
            $chunk = @fread($this->socket, $length - strlen($buffer));
            if ($chunk === false || $chunk === '') {
                $meta = stream_get_meta_data($this->socket);
                if (!empty($meta['timed_out'])) {
                    throw new RuntimeException('Timeout aguardando dados do broker ActiveMQ via AMQP.');
                }
                throw new RuntimeException('Conexão encerrada pelo broker ActiveMQ.');
            }
            $buffer .= $chunk;
        }
        return $buffer;
    }
}
