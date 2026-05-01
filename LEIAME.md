# P2P Mensagens — Guia Rápido

## Requisitos
- Python 3.10+ (apenas para compilar)
- Windows 10 ou superior nos 5 computadores

## Como gerar o .exe (fazer uma vez só)

1. Instale o Python em qualquer máquina
2. Execute o `build.bat` com duplo clique
3. O arquivo `dist\P2PMensagens.exe` será gerado
4. Copie esse `.exe` para os 5 computadores — **não precisa instalar Python neles**

## Como usar

1. Abra `P2PMensagens.exe` em cada computador
2. Digite seu nome e clique em **▶ Iniciar**
3. O app vai para a **bandeja do sistema** (ícone azul perto do relógio)
4. Os computadores se descobrem automaticamente via UDP broadcast
5. Selecione o destino no combo, escreva a mensagem e clique **✉ Enviar Recado**
6. O destinatário recebe um **pop-up no canto da tela** com auto-fechamento em 30 s

## Portas necessárias no Firewall do Windows

Execute nos 5 computadores (como Administrador):

```
netsh advfirewall firewall add rule name="P2P TCP 5555" dir=in action=allow protocol=TCP localport=5555
netsh advfirewall firewall add rule name="P2P UDP 5556" dir=in action=allow protocol=UDP localport=5556
```

## Histórico de mensagens

Salvo automaticamente em:
`C:\Users\<usuário>\AppData\Roaming\P2PMensagens\historico.json`

## Dica: iniciar com o Windows

1. Pressione `Win + R` → digite `shell:startup`
2. Crie um atalho para `P2PMensagens.exe` nessa pasta
