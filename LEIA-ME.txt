SERVIDOR DO FLOCORIOS

O que ele faz
- Roda as partidas. Se o dono da sala sair, a sala continua e outro jogador vira dono.
- Guarda as contas: nome, progresso, amigos e admin. A senha fica embaralhada, nunca em texto.
- Guarda os buffs e nerfs do admin e manda para todo mundo.
- Também abre o jogo no navegador, no mesmo endereço.

1. COLOCAR NA INTERNET (Render, plano grátis)
- Crie um repositório no github.com e envie todos os arquivos desta pasta, inclusive "publico".
- Em render.com: New > Web Service > escolha o repositório.
  Build Command: echo pronto
  Start Command: node servidor.js
- O Render mostra um endereço parecido com https://flocorios.onrender.com
- No navegador, é só abrir esse endereço. Nos aplicativos: Jogar online > Servidor > cole o endereço.

2. GUARDAR AS CONTAS DE VERDADE (importante)
O plano grátis do Render apaga os arquivos quando o servidor dorme ou reinicia.
Para as contas não sumirem, use um banco Postgres e coloque o endereço dele em
Environment > DATABASE_URL. O servidor cria a tabela sozinho.
- O Postgres grátis do próprio Render vence em 30 dias.
- Você também pode usar o Postgres de outro serviço, como Neon ou Supabase.
Sem DATABASE_URL, as contas ficam no arquivo contas.json (bom para rodar no seu PC).
Se o servidor perder uma conta, ela volta quando a pessoa entra pelo aparelho que já tinha a conta.

3. TESTAR NO SEU PC
- Instale o Node.js (nodejs.org) e abra LIGAR-NO-PC.bat. Entre em http://localhost:3000
- Na mesma rede Wi-Fi, os amigos abrem http://IP-DO-SEU-PC:3000

Opções: PORT, MAX_JOGADORES (200), DATABASE_URL, DADOS (arquivo dos buffs), CONTAS (arquivo das contas)
