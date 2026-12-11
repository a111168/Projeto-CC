import argparse

from config import ler_configuracao 

def main():
    parser = argparse.ArgumentParser(description="Sistema de Vigilância e Alerta Ambiental")
    # Positional arguments
    parser.add_argument("role", choices=["broker", "publisher", "subscriber"], help="Papel a desempenhar: broker, publisher ou subscriber")

    # Required arguments
    parser.add_argument("--id", required=True, help="Identificador do processo")
    parser.add_argument("--config", required=True, help="Caminho absoluto para o ficheiro de configuração")
    
    # Parse the command-line arguments
    args = parser.parse_args()

    print(f"[*] A arrancar processo {args.role.upper()} | ID: {args.id} | Config: {args.config}")

    # 1. Read the configuration file
    configuracoes = ler_configuracao(args.config)
    print(f"[*] Configurações lidas: {configuracoes}")

    # 2. Pass the process ID and configuration to the main function
    if args.role == "broker":
        print("-> Lógica do Broker a ser executada...")
        import broker
        broker.iniciar(args.id, configuracoes)

    elif args.role == "publisher":
        print("-> Lógica do Publisher a ser executada...")
        import publisher
        publisher.iniciar(args.id, configuracoes)

    elif args.role == "subscriber":
        print("-> Lógica do Subscriber a ser executada...")
        import subscriber
        subscriber.iniciar(args.id, configuracoes)


if __name__ == "__main__":
    main()