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
## Links utiles

Link al drive: https://drive.google.com/drive/folders/1by-SlAC0BJQCaNbZXL_gma3HFaXrwbnl?usp=sharing
