// Comando worker: proceso del nodo. Hoy solo arranca, valida su configuración y
// responde /healthz; la lógica llega en los Bloques 2-4.
package main

import "github.com/John31415/storm/internal/service"

func main() {
	service.Main(service.Options{Component: "worker"})
}
