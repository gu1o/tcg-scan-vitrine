<p align="center">
  <img src="frontend/icons/logo.png" alt="TCG Scan" width="480">
</p>

**TCG Scan** mostra o preço de cartas de Pokémon TCG ao vivo, durante a stream. O streamer coloca a carta na frente da webcam, o sistema reconhece qual é e um overlay transparente no OBS exibe a imagem da carta com o preço em reais.

**Site:** [tcg-scan.com](https://tcg-scan.com)

## Recursos

- Reconhecimento da carta pela webcam, em tempo real, sobre o catálogo completo.
- Preços do mercado brasileiro, atualizados todos os dias.
- Overlay transparente para o OBS, com animação de entrada e saída.
- Busca manual pelo número da carta quando a câmera não reconhece.
- Portal do streamer: conta por e-mail ou Twitch, aprovação pelo admin e links prontos para o painel e o OBS.
- Painel administrativo com aprovação de contas, salas ao vivo e métricas de uso.

## Como usar

1. Crie sua conta no portal e aguarde a aprovação.
2. Em **Minha conta**, copie o link do **painel** e abra no navegador com a webcam.
3. Copie o link do **overlay** e adicione no OBS como fonte de navegador.
4. Coloque a carta na área marcada do painel: a carta e o preço aparecem na live.

## Stack

Node.js (Fastify, Socket.io), Python (OpenCV), PostgreSQL e HTML/CSS/JS puro, sem framework nem build.

## Status

Em testes fechados com streamers convidados.
