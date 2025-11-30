# Taller de Programacion Rustaceos

## Integrantes

- Ulises Distéfano - 111883
- Luciano Costa - 102104
- José Ignacio Blua - 111398
- Mateo Liberini - 104867

## Como usar 

A continuacion se detallan los pasos para compilar y ejecutar el programa.

### Compilacion
Para compilar la aplicacion debemos ejecutar el siguiente comando: `cargo build --release`.

Es necesario tener el comando **nasm** en el PATH del sistema. **Nasm** otorga un boost de velocidad para tareas de encodind/decoding.
Tambien se debe compilar con el flag `target-cpu=native` para tener un boost de velocidad para la conversion de YUV a RGB.

## Crates necesarias
- opencv
- openh264
- rand
- eframe
- egui

### Como correr
Para ejecutar la aplicacion se debe ejecutar primero el signaling server y luego la interfaz. Para ello desde una terminal se debe
ejecutar el siguiente comando: `cargo run --bin signaling_server config/app.conf`. Y en otra se debe ejecutar: `cargo run --release --bin demo_chat_ui config/app.conf`.

Para poder ver el funcionamiento con 2 computadoras distintas se debe seguir los pasos previamente mencionados en una computadora y luego
en otra computadora volver a ejecutar: `cargo run --release --bin demo_chat_ui config/app.conf`. 

Una vez levantada la aplicacion en ambas computadoras se debe realizar lo siguiente, en ambas computadoras completar el campo del signaling
server con la IP de la computadora donde se levanto este, luego en donde pide la IP del peer, completar el campo con el IP de la computadora
que se este utilizando. Una vez realizado los pasos previos, en una computadora presionar iniciar llamada y en la otra unirse a llamada.

## Como testear
Se debe ejecutar `cargo test`

## Protocolo Cliente-Servidor

El protocolo define la comunicación entre clientes y servidor mediante mensajes codificados en texto.  

El **cliente envía eventos** al servidor, que incluyen:

- `register`
- `login`
- `logout`
- `bye`
- `call` (llamada entrante)
- `reply` (respuesta a la llamada)
- `answer` (SDP answer)
- `users` (consulta de estado de usuarios)

El **servidor responde al cliente** con dos tipos de mensajes posibles:

1. **ack**: Respuesta directa a un evento enviado por el cliente.
2. **event**: Notificación de eventos que provienen de otros clientes y son reenviados a través del servidor.

### Tipos de `event` que recibe el cliente

Cuando el servidor reenvía eventos de otros clientes, los eventos pueden ser:

- **`call`**: Indica que otro usuario está iniciando una llamada.  
  Payload:  
  - `id`: ID del usuario que llama  
  - `username`: Nombre de usuario que llama  

- **`reply`**: Contiene la respuesta a la llamada (SDP o rechazo) del usuario que recibió la llamada.  
  Payload:  
  - `sdp`: SDP generado por el usuario que responde (o vacío si rechazó)  
  - `username`: Nombre de usuario que respondió  

- **`answer`**: Contiene el SDP answer final para establecer la conexión de la llamada.  
  Payload:  
  - `sdp`: SDP answer del usuario que respondió; **vacío si la negociación falló**  

- **`users`**: Información del estado actual de todos los usuarios conectados al servidor.  
  Payload:  
  - Clave: ID del usuario  
  - Valor: `username:estado` (`connected`, `disconnected`, `busy`)

## Formato de los mensajes

Todos los mensajes se codifican como:
- `msg_type`: `"ack"` o `"event"`  
- `payload`: pares `clave=valor` separados por `;`  
- Todos los valores y claves son strings  
- Caracteres reservados `|` y `;` en claves o valores se reemplazan por `_` al codificar (`encode`)  

Ejemplos:

```text
ack|command=login;status=ok;reason=;id=123
event|command=call;id=42;username=Lucho
```

### Estructura de los mensajes `ack`

Los mensajes `ack` son respuestas directas del servidor a eventos enviados por el cliente.  
Contienen al menos las siguientes claves en el `payload`:

- `command` (opcional, si aplica): Nombre del comando que el cliente envió.  
- `status`: `"ok"` o `"error"`  
- `reason`: Descripción del error si `status="error"`, vacío si `status="ok"`  

Ejemplos:

**Registro exitoso:**

```text
ack|command=register;status=ok;reason=
```
**Login exitoso:**
```text
ack|command=login;status=ok;reason=;id=123
```

**Error en registro:**
```text
ack|status=error;reason=Username already exists
```


## Links utiles

Link al drive: https://drive.google.com/drive/folders/1by-SlAC0BJQCaNbZXL_gma3HFaXrwbnl?usp=sharing
