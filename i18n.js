(() => {
  const dictionaries = {
    es: {
      'meta.title':'Zynchro — salas compartidas, tres apps',
      'meta.description':'Zynchro conecta Metrolist, BitChord y Mochy en salas de música compartidas, desde un solo servidor.',
      'language.label':'Idioma de la página', 'language.auto':'Auto · región',
      'nav.deploy':'Despliegue','nav.quick':'Accesos rápidos',
      'menu.overline':'MAPA DEL SITIO','menu.title':'¿A dónde vamos?','menu.close':'Cerrar accesos rápidos',
      'menu.how.title':'¿Cómo funciona?','menu.how.body':'Tres protocolos, una sala',
      'menu.compat.title':'Códigos compartidos','menu.compat.body':'8 dígitos, 6 también','menu.base.title':'Origen y autoría','menu.base.body':'Del ejemplo de metroserver al motor propio',
      'menu.apps.title':'Conecta tus apps','menu.apps.body':'Configura la URL de tu sala','menu.foot':'El puente está listo para cruzar.',
      'hero.eyebrow':'SERVIDOR HÍBRIDO · RUST','hero.title':'Tres apps.<br>Una <em>sala.</em>',
      'hero.intro':'Música sincronizada entre Metrolist, BitChord y Mochy, compartiendo el mismo servidor y el mismo instante.',
      'hero.deploy':'Ponerlo en marcha','hero.code':'Ver el código','hero.note':'Sin modificar los clientes','hero.arttop':'01 / UN NÚCLEO','hero.artaria':'Metrolist, BitChord y Mochy se conectan a una sala compartida','hero.index':'TRES PROTOCOLOS · FLUJO BIDIRECCIONAL','hero.meet':'CONOCE A','hero.metrolist.aria':'Conoce Metrolist en el repositorio oficial de la app','hero.bitchord.aria':'Conoce BitChord en el repositorio oficial de la app','hero.mochy.aria':'Conoce Mochy en el repositorio oficial de la app',
      'bridge.label':'EL PUENTE','bridge.title':'Un núcleo.<br><span>Tres protocolos.</span>',
      'bridge.body':'Lo que Zynchro ejecuta de verdad es motor propio. Una sala en Zynchro vive en un modelo normalizado nuestro — una sola forma neutral de decir «esta es la cola, estas son las personas, por aquí va la canción» — que ninguna de las tres apps habla de forma nativa. Sobre ese modelo construimos:',
      'bridge.list.metro':'<strong>el lado Metrolist</strong> — conservado del proyecto original y adaptado para hablar con nuestro modelo en vez de hablarse a sí mismo;',
      'bridge.list.bit':'<strong>el lado BitChord</strong> — construido aquí, para que el idioma propio de BitChord (sus llamadas web y sus mensajes JSON) lleguen a las mismas salas;',
      'bridge.list.mochy':'<strong>el lado Mochy</strong> — también construido aquí, para su protocolo «listen 2gather»;',
      'bridge.list.live':'<strong>la traducción en vivo entre los tres</strong> — cualquier app puede ser anfitriona, cualquier app puede unirse, y un cambio de pista sugerido desde cualquier app llega a las demás en su propio idioma, en ambos sentidos;',
      'bridge.list.codes':'<strong>el sistema de códigos de sala</strong> — una familia de códigos de 8 dígitos que las tres apps pueden teclear (forma corta de 6 para BitChord y Mochy; añadir 00 a la forma final de 6 devuelve a Metrolist, a la misma sala)',
      'transport.label':'A / TRANSPORTE','transport.title':'Un puerto.<br>La sala compartida.',
      'transport.body':'Un solo listener sirve los tres adaptadores. La traducción bidireccional mantiene un estado compartido para miembros, reproducción y cola, sin importar qué app use cada persona.',
      'compat.label':'B / CÓDIGOS COMPARTIDOS','compat.title':'Ocho dígitos.<br>Seis también.',
      'compat.body':'Zynchro genera códigos canónicos de 8 dígitos. Metrolist usa los 8; BitChord y Mochy también reconocen un alias formado por los primeros 6. Esos códigos apuntan a la misma sala.',
      'compat.note':'En sentido inverso, un código de 6 dígitos de BitChord o Mochy entra en Metrolist añadiendo 00 al final; Zynchro lo resuelve hacia la misma sala.',
      'compat.canonical':'CANÓNICO · METROLIST','compat.alias':'ALIAS · BITCHORD + MOCHY',
      'deploy.label':'DESPLIEGUE','deploy.title':'Tu servidor,<br><em>tu sala.</em>',
      'deploy.intro':'No hace falta saber Rust ni preparar un servidor desde cero. Elige el camino que te acomode: Render para empezar fácil, o Railway y VPS si ya tienes más experiencia.',
      'render.mode':'MODO FÁCIL · RENDER','render.step0.title':'Primero: ten una cuenta de Render','render.step0.body':'Si aún no tienes, créala y conecta tu cuenta de GitHub. Es el único requisito antes de empezar.',
      'render.step1.title':'Crea un Web Service','render.step1.body':'En Render, pulsa <b>New + → Web Service</b>. Elige la opción para desplegar desde un repositorio Git.',
      'render.step2.title':'Pega la dirección del repo','render.step2.body':'Copia esta URL y pégala en Render para encontrar el proyecto:','render.copy':'Copiar','render.copied':'Copiada',
      'render.step3.title':'Selecciona Docker','render.step3.body':'Cuando pregunte cómo construirlo, usa Docker. Deja que Render detecte el Dockerfile del proyecto.',
      'render.step4.title':'Revisa y crea el servicio','render.step4.body':'Confirma la configuración: usa el puerto 8080, añade un disco persistente en /data, define DATABASE_FILE=/data/zynchro.db y pulsa para desplegar. La comprobación de salud es /healthz.',
      'render.step5.title':'Espera el “Live” y copia tu URL','render.step5.body':'Render mostrará el progreso. Cuando termine, abre la dirección del servicio y úsala en las apps.',
      'render.console.aria':'Ejemplo del orden de despliegue de un Web Service Docker','render.console.live':'EN LÍNEA',
      'render.console.1':'Revisando el último commit de main','render.console.2':'Detectando Dockerfile',
      'render.console.3':'Construyendo imagen del servidor…','render.console.4':'Build completado',
      'render.console.5':'Iniciando Web Service…','render.console.6':'Comprobando /healthz',
      'render.console.7':'Tu servidor está en línea ✨','render.console.caption':'VISTA ILUSTRATIVA · Render puede mostrar otros mensajes',
      'render.open':'Abrir Render y desplegar','render.final':'Copia la URL pública. Metrolist usa <code>wss://</code>; BitChord usa <code>https://</code>; Mochy acepta la URL del servidor con o sin <code>https://</code> y <code>/l2g</code>.',
      'release.kicker':'GUÍA DE DESCARGA','release.title':'Elige el archivo adecuado','release.intro':'El nombre del archivo suele indicar la plataforma y la arquitectura. Comprueba qué admite tu dispositivo antes de instalar.',
      'release.arm64.title':'Android · ARM de 64 bits','release.arm64.body':'Para la mayoría de teléfonos y tabletas Android recientes.','release.armv7.title':'Android · ARM de 32 bits','release.armv7.body':'Para dispositivos Android antiguos o que solo admiten aplicaciones de 32 bits.',
      'release.x64.title':'Android · Intel/AMD de 64 bits','release.x64.body':'Para dispositivos Android x86_64 y emuladores; algunos TV box lo usan, pero la arquitectura de cada televisor varía.',
      'release.universal.title':'Posible APK universal','release.universal.body':'Si el APK no lleva sufijo de arquitectura y la publicación ofrece una sola variante, normalmente sirve para varias arquitecturas. Confirma las notas de esa versión.',
      'release.filename.title':'Lee el nombre completo','release.filename.body':'Por ejemplo, <code>desktop-linux-arm64…AppImage</code> es para Linux de escritorio, no un APK. <code>.dmg</code> suele ser macOS; <code>.exe</code>, Windows.',
      'release.question':'¿Quieres abrir las descargas oficiales de','release.question.end':'?','release.cancel':'No, regresar','release.confirm':'Sí, llévame allí','release.close':'Cerrar guía','release.trigger.title':'Guía de descarga',
      'release.metrolist.aria':'Abrir la guía y descargas de Metrolist','release.bitchord.aria':'Abrir la guía y descargas de BitChord','release.mochy.aria':'Abrir la guía y descargas de Mochy',
      'deploy.railway.level':'MODO INTERMEDIO','deploy.railway.body':'Conecta el repo y deja que Railway construya el servidor. Revisa el volumen persistente y las variables de entorno.','deploy.railway.link':'Ver pasos para Railway ↗',
      'deploy.vps.level':'MODO AVANZADO','deploy.vps.body':'Para administrar tu propio servidor: configurar Docker o el binario, almacenamiento, proxy y servicio del sistema.','deploy.vps.link':'Ver guía técnica ↗',
      'deploy.manual':'¿Ya usas Docker? Ver comandos manuales','deploy.readme':'Detalles y otras opciones en README',
      'clients.label':'CONECTA TUS APPS','clients.metro':'Usa la URL literal con wss:// (la app no añade ruta y rechaza URLs sin wss://); ws:// solo en red local. Sirven wss://host y wss://host/ws: Zynchro atiende /ws, /ws/ y la raíz.','clients.bit':'Usa la URL base HTTPS; la app añade /healthz, /api/* y /ws/parties/* por su cuenta. Abrir la URL base en el navegador devuelve un JSON de servicio con los tres protocolos.','clients.mochy':'Añádela en Ajustes → Together; acepta la URL con o sin https:// y /l2g, y comprueba /l2g/health (protocol 1, mode rooms). No envía foto ni handle; las portadas deben ser https://.','clients.beta':'En beta · 8 rondas de pruebas en dispositivos reales · 199 pruebas en verde · registro en AGENTS.md',
      'clients.rendernote.title':'NOTA · RENDER GRATIS','clients.rendernote.body':'Si usas Render gratis, el servidor puede tardar entre 30 y 50 segundos en responder tras estar inactivo; no está roto. Se duerme tras 15 minutos sin actividad. Con una cuenta de paga, los arranques en frío y las suspensiones dejan de ser notorios.',
      'base.label':'ORIGEN / AUTORÍA','base.title':'Tres orígenes.<br><em>Una obra.</em>',
      'base.intro':'Zynchro partió de metroserver, el servidor de Metrolist, como ejemplo de arquitectura. Hoy corre con motor propio y un modelo normalizado de salas: el lado Metrolist se conservó y adaptó; BitChord y Mochy se construyeron aquí.','base.flow.aria':'Metrolist, BitChord y Mochy se unen en el motor propio de Zynchro',
      'base.source.core':'metroserver · punto de partida','base.result.sub':'UN SERVIDOR · TRES PROTOCOLOS','base.result.status':'MOTOR PROPIO',
      'base.credits':'QUIÉNES LO HICIERON','base.credits.meta':'01 PROYECTO / 02 APORTES','base.colophon':'METROLIST × BITCHORD × MOCHY · IMAGINADO POR LENOXLKZ',
      'credit.lenox.role':'01 / GUIÓN','credit.lenox.meta':'IDEA · DIRECCIÓN','credit.lenox.body':'Guionista del proyecto: define el concepto, el rumbo y la historia que une las tres apps.','credit.lenox.sig':'GUION · PLANO','credit.lenox.photo':'Foto de perfil de Lenoxlkz',
      'credit.glm.role':'02 / ARQUITECTURA','credit.glm.meta':'SISTEMA · CONSTRUCCIÓN','credit.glm.body':'Arquitecto del sistema: convierte el guion en estructura, conecta protocolos y levanta el puente.','credit.glm.sig':'ARQUITECTURA · OBRA','credit.glm.logo':'Logotipo oficial de Z.ai, plataforma de Zhipu AI',
      'footer.tagline':'Un servidor. Tres protocolos. Una sala.','footer.github':'Código abierto en GitHub ↗','footer.credit':'Página Pages creada con GPT-6 Luna x Lenoxlkz',
      'copy.success':'URL copiada. Pégala en Render.','copy.fail':'No se pudo copiar; mantén pulsada la URL para copiarla.'
    },
    en: {
      'meta.title':'Zynchro — shared rooms, three apps','meta.description':'Zynchro connects Metrolist, BitChord and Mochy in shared music rooms through one hybrid Rust server.',
      'language.label':'Page language','language.auto':'Auto · region','nav.deploy':'Deploy','nav.quick':'Quick access',
      'menu.overline':'SITE MAP','menu.title':'Where to next?','menu.close':'Close quick access',
      'menu.how.title':'How does it work?','menu.how.body':'Three protocols, one room','menu.compat.title':'Shared codes','menu.compat.body':'8 digits, 6 too','menu.base.title':'Origin and authorship','menu.base.body':'From the metroserver example to our own engine',
      'menu.apps.title':'Connect your apps','menu.apps.body':'Set your room server URL','menu.foot':'The bridge is ready to cross.',
      'hero.eyebrow':'HYBRID SERVER · RUST','hero.title':'Three apps.<br>One <em>room.</em>','hero.intro':'Synchronized music across Metrolist, BitChord and Mochy, sharing the same server and the same moment.',
      'hero.deploy':'Get it running','hero.code':'View source','hero.note':'No client changes required','hero.arttop':'01 / ONE CORE','hero.artaria':'Metrolist, BitChord and Mochy connect to one shared room','hero.index':'THREE PROTOCOLS · TWO-WAY FLOW','hero.meet':'MEET','hero.metrolist.aria':'Meet Metrolist at its official app repository','hero.bitchord.aria':'Meet BitChord at its official app repository','hero.mochy.aria':'Meet Mochy at its official app repository',
      'bridge.label':'THE BRIDGE','bridge.title':'One core.<br><span>Three protocols.</span>','bridge.body':'What Zynchro actually runs is its own engine. A room in Zynchro lives in a normalized model of our own — one neutral way of saying “this is the queue, these are the people, this is where the song is” — that none of the three apps speaks natively. On top of that model we built:',
      'bridge.list.metro':'<strong>the Metrolist side</strong> — kept from the original project and adapted to talk to our model instead of to itself;',
      'bridge.list.bit':'<strong>the BitChord side</strong> — built here, so the way BitChord itself talks (its web calls and its JSON messages) reaches the same rooms;',
      'bridge.list.mochy':'<strong>the Mochy side</strong> — built here too, for its “listen 2gather” protocol;',
      'bridge.list.live':'<strong>the live translation between the three</strong> — any app can host, any app can join, and a track change suggested from any app reaches the others in their own language, in both directions;',
      'bridge.list.codes':'<strong>the room-code system</strong> — one family of 8-digit codes that all three apps can type (a short 6-digit form for BitChord and Mochy; appending 00 to the final 6-digit form returns to Metrolist, to the same room)',
      'transport.label':'A / TRANSPORT','transport.title':'One port.<br>One shared room.','transport.body':'A single listener serves all three adapters. Two-way translation keeps members, playback, and the queue in one shared state, whichever app each person uses.',
      'compat.label':'B / SHARED CODES','compat.title':'Eight digits.<br>Six, too.','compat.body':'Zynchro creates canonical 8-digit codes. Metrolist uses all 8; BitChord and Mochy also recognize an alias made from the first 6. Those codes point to the same room.','compat.note':'The other way around, append 00 to a 6-digit code from BitChord or Mochy to join in Metrolist; Zynchro resolves it to the same room.','compat.canonical':'CANONICAL · METROLIST','compat.alias':'ALIAS · BITCHORD + MOCHY',
      'deploy.label':'DEPLOY','deploy.title':'Your server,<br><em>your room.</em>','deploy.intro':'You don’t need to know Rust or set up a server from scratch. Choose what suits you: Render for an easy start, or Railway and a VPS if you have more experience.',
      'render.mode':'EASY MODE · RENDER','render.step0.title':'First: get a Render account','render.step0.body':'If you don’t have one yet, create it and connect your GitHub account. That’s the only prerequisite.',
      'render.step1.title':'Create a Web Service','render.step1.body':'In Render, choose <b>New + → Web Service</b>. Select the option to deploy from a Git repository.',
      'render.step2.title':'Paste the repository URL','render.step2.body':'Copy this URL and paste it into Render to find the project:','render.copy':'Copy','render.copied':'Copied',
      'render.step3.title':'Choose Docker','render.step3.body':'When asked how to build, choose Docker. Let Render detect the project’s Dockerfile.',
      'render.step4.title':'Review and create the service','render.step4.body':'Confirm the settings: use port 8080, add a persistent disk at /data, set DATABASE_FILE=/data/zynchro.db and start the deploy. The health check is /healthz.',
      'render.step5.title':'Wait for “Live” and copy your URL','render.step5.body':'Render will show the progress. When it’s done, open your service URL and use it in the apps.',
      'render.console.aria':'Illustrative Docker Web Service deployment sequence','render.console.live':'LIVE','render.console.1':'Checking out the latest commit on main','render.console.2':'Detecting Dockerfile','render.console.3':'Building the server image…','render.console.4':'Build complete','render.console.5':'Starting Web Service…','render.console.6':'Checking /healthz','render.console.7':'Your server is live ✨','render.console.caption':'ILLUSTRATIVE VIEW · Render may show different messages',
      'render.open':'Open Render and deploy','render.final':'Copy your public URL. Metrolist uses <code>wss://</code>; BitChord uses <code>https://</code>; Mochy accepts the server URL with or without <code>https://</code> and <code>/l2g</code>.',
      'release.kicker':'DOWNLOAD GUIDE','release.title':'Choose the right file','release.intro':'The filename often tells you the platform and CPU architecture. Check what your device supports before installing.',
      'release.arm64.title':'Android · 64-bit ARM','release.arm64.body':'For most recent Android phones and tablets.','release.armv7.title':'Android · 32-bit ARM','release.armv7.body':'For older Android devices or devices that only support 32-bit apps.',
      'release.x64.title':'Android · 64-bit Intel/AMD','release.x64.body':'For x86_64 Android devices and emulators. Some TV boxes use it, but TV hardware varies.',
      'release.universal.title':'Possibly a universal APK','release.universal.body':'If the APK has no ABI suffix and the release offers one variant, it usually supports multiple architectures. Check that release’s notes.',
      'release.filename.title':'Read the full filename','release.filename.body':'For example, <code>desktop-linux-arm64…AppImage</code> is for Linux desktop, not an APK. <code>.dmg</code> usually means macOS; <code>.exe</code> means Windows.',
      'release.question':'Open the official downloads for','release.question.end':'?','release.cancel':'No, go back','release.confirm':'Yes, take me there','release.close':'Close guide','release.trigger.title':'Download guide',
      'release.metrolist.aria':'Open the Metrolist download guide','release.bitchord.aria':'Open the BitChord download guide','release.mochy.aria':'Open the Mochy download guide',
      'deploy.railway.level':'INTERMEDIATE','deploy.railway.body':'Connect the repo and let Railway build the server. Check the persistent volume and environment variables.','deploy.railway.link':'Railway setup steps ↗',
      'deploy.vps.level':'ADVANCED','deploy.vps.body':'For managing your own server: configure Docker or the binary, storage, proxy, and system service.','deploy.vps.link':'Technical deployment guide ↗',
      'deploy.manual':'Already use Docker? Show commands','deploy.readme':'More details and options in README',
      'clients.label':'CONNECT YOUR APPS','clients.metro':'Use the literal wss:// URL (the app adds no path and rejects URLs without wss://); ws:// only on a local network. Both wss://host and wss://host/ws work: Zynchro serves /ws, /ws/ and the root.','clients.bit':'Use the HTTPS base URL; the app adds /healthz, /api/* and /ws/parties/* on its own. Opening the base URL in a browser returns a service-info JSON listing all three protocols.','clients.mochy':'Add it in Settings → Together; it accepts the URL with or without https:// and /l2g, and checks /l2g/health (protocol 1, mode rooms). It sends no photo or handle; covers must be https://.','clients.beta':'Beta · 8 rounds of testing on real devices · 199 tests passing · log in AGENTS.md',
      'clients.rendernote.title':'NOTE · RENDER FREE','clients.rendernote.body':'On Render’s free plan, the server can take 30–50 seconds to respond after being idle; it is not broken. It sleeps after 15 minutes without activity. On a paid plan, cold starts and sleep periods are no longer noticeable.',
      'base.label':'ORIGIN / CREDITS','base.title':'Three origins.<br><em>One creation.</em>','base.intro':'Zynchro started from metroserver, Metrolist’s server, as an architecture example. Today it runs on its own engine and a normalized room model: the Metrolist side was kept and adapted; BitChord and Mochy were built here.','base.flow.aria':'Metrolist, BitChord and Mochy come together in Zynchro’s own engine',
      'base.source.core':'metroserver · starting point','base.result.sub':'ONE SERVER · THREE PROTOCOLS','base.result.status':'OWN ENGINE',
      'base.credits':'THE PEOPLE BEHIND IT','base.credits.meta':'01 PROJECT / 02 CONTRIBUTORS','base.colophon':'METROLIST × BITCHORD × MOCHY · CONCEIVED BY LENOXLKZ',
      'credit.lenox.role':'01 / STORY','credit.lenox.meta':'IDEA · DIRECTION','credit.lenox.body':'Project writer: shapes the concept, direction, and story that bring the three apps together.','credit.lenox.sig':'SCRIPT / BLUEPRINT','credit.lenox.photo':'Lenoxlkz’s GitHub profile photo',
      'credit.glm.role':'02 / ARCHITECTURE','credit.glm.meta':'SYSTEM · BUILD','credit.glm.body':'System architect: turns the story into structure, connects the protocols, and builds the bridge.','credit.glm.sig':'ARCHITECT / BUILDER','credit.glm.logo':'Official Z.ai logo, from Zhipu AI',
      'footer.tagline':'One server. Three protocols. One room.','footer.github':'Open source on GitHub ↗','footer.credit':'Pages site created with GPT-6 Luna x Lenoxlkz',
      'copy.success':'URL copied. Paste it into Render.','copy.fail':'Could not copy; press and hold the URL to copy it.'
    },
    pt: {
      'meta.title':'Zynchro — salas partilhadas, três apps','meta.description':'Zynchro liga Metrolist, BitChord e Mochy em salas de música partilhadas através de um servidor híbrido em Rust.',
      'language.label':'Idioma da página','language.auto':'Auto · região','nav.deploy':'Implementação','nav.quick':'Acessos rápidos',
      'menu.overline':'MAPA DO SITE','menu.title':'Para onde vamos?','menu.close':'Fechar acessos rápidos',
      'menu.how.title':'Como funciona?','menu.how.body':'Três protocolos, uma sala','menu.compat.title':'Códigos partilhados','menu.compat.body':'8 dígitos, 6 também','menu.base.title':'Origem e autoria','menu.base.body':'Do exemplo do metroserver ao motor próprio',
      'menu.apps.title':'Ligue as suas apps','menu.apps.body':'Configure o URL do servidor','menu.foot':'A ponte está pronta para atravessar.',
      'hero.eyebrow':'SERVIDOR HÍBRIDO · RUST','hero.title':'Três apps.<br>Uma <em>sala.</em>','hero.intro':'Música sincronizada entre Metrolist, BitChord e Mochy, partilhando o mesmo servidor e o mesmo instante.',
      'hero.deploy':'Pôr a funcionar','hero.code':'Ver o código','hero.note':'Sem alterar as apps','hero.arttop':'01 / UM NÚCLEO','hero.artaria':'Metrolist, BitChord e Mochy ligam-se à mesma sala partilhada','hero.index':'TRÊS PROTOCOLOS · FLUXO NOS DOIS SENTIDOS','hero.meet':'CONHEÇA','hero.metrolist.aria':'Conheça o Metrolist no repositório oficial da app','hero.bitchord.aria':'Conheça o BitChord no repositório oficial da app','hero.mochy.aria':'Conheça o Mochy no repositório oficial da app',
      'bridge.label':'A PONTE','bridge.title':'Um núcleo.<br><span>Três protocolos.</span>',      'bridge.body':'O que o Zynchro executa de verdade é o motor próprio. Uma sala no Zynchro vive num modelo normalizado nosso — uma única forma neutra de dizer «esta é a fila, estas são as pessoas, é por aqui que vai a canção» — que nenhuma das três apps fala de forma nativa. Sobre esse modelo construímos:',
      'bridge.list.metro':'<strong>o lado Metrolist</strong> — conservado do projeto original e adaptado para falar com o nosso modelo em vez de falar consigo mesmo;',
      'bridge.list.bit':'<strong>o lado BitChord</strong> — construído aqui, para que a forma própria de falar do BitChord (as suas chamadas web e as suas mensagens JSON) chegue às mesmas salas;',
      'bridge.list.mochy':'<strong>o lado Mochy</strong> — também construído aqui, para o seu protocolo «listen 2gather»;',
      'bridge.list.live':'<strong>a tradução em direto entre os três</strong> — qualquer app pode ser anfitriã, qualquer app pode entrar, e uma mudança de música sugerida a partir de qualquer app chega às outras no seu próprio idioma, nos dois sentidos;',
      'bridge.list.codes':'<strong>o sistema de códigos de sala</strong> — uma família de códigos de 8 dígitos que as três apps podem escrever (forma curta de 6 para BitChord e Mochy; acrescentar 00 à forma final de 6 devolve ao Metrolist, à mesma sala)',
      'transport.label':'A / TRANSPORTE','transport.title':'Uma porta.<br>Uma sala partilhada.','transport.body':'Um único listener serve os três adaptadores. A tradução nos dois sentidos mantém membros, reprodução e fila num estado partilhado, qualquer que seja a app usada.',
      'compat.label':'B / CÓDIGOS PARTILHADOS','compat.title':'Oito dígitos.<br>Seis também.','compat.body':'O Zynchro gera códigos canónicos de 8 dígitos. Metrolist usa os 8; BitChord e Mochy também reconhecem o alias dos primeiros 6. Esses códigos apontam para a mesma sala.','compat.note':'No sentido inverso, acrescente 00 a um código de 6 dígitos do BitChord ou Mochy para entrar no Metrolist; o Zynchro resolve-o para a mesma sala.','compat.canonical':'CANÓNICO · METROLIST','compat.alias':'ALIAS · BITCHORD + MOCHY',
      'deploy.label':'IMPLEMENTAÇÃO','deploy.title':'O seu servidor,<br><em>a sua sala.</em>','deploy.intro':'Não precisa de conhecer Rust nem preparar um servidor do zero. Escolha o caminho ideal: Render para começar facilmente, Railway ou VPS para quem já tem experiência.',
      'render.mode':'MODO FÁCIL · RENDER','render.step0.title':'Primeiro: tenha uma conta Render','render.step0.body':'Se ainda não tem, crie uma e ligue a sua conta GitHub. É o único requisito para começar.',
      'render.step1.title':'Crie um Web Service','render.step1.body':'No Render, escolha <b>New + → Web Service</b>. Selecione a opção para implementar a partir de um repositório Git.',
      'render.step2.title':'Cole o URL do repositório','render.step2.body':'Copie este URL e cole-o no Render para encontrar o projeto:','render.copy':'Copiar','render.copied':'Copiado',
      'render.step3.title':'Selecione Docker','render.step3.body':'Quando lhe perguntarem como compilar, escolha Docker. Deixe o Render detetar o Dockerfile do projeto.',
      'render.step4.title':'Reveja e crie o serviço','render.step4.body':'Confirme as definições: use a porta 8080, acrescente um disco persistente em /data, defina DATABASE_FILE=/data/zynchro.db e inicie a implementação. A verificação de saúde é /healthz.',
      'render.step5.title':'Espere por “Live” e copie o URL','render.step5.body':'O Render mostra o progresso. No fim, abra o URL do serviço e use-o nas apps.',
      'render.console.aria':'Exemplo da sequência de implementação de um Web Service Docker','render.console.live':'ATIVO','render.console.1':'A verificar o último commit de main','render.console.2':'A detetar Dockerfile','render.console.3':'A construir a imagem do servidor…','render.console.4':'Compilação concluída','render.console.5':'A iniciar o Web Service…','render.console.6':'A verificar /healthz','render.console.7':'O seu servidor está online ✨','render.console.caption':'VISTA ILUSTRATIVA · O Render pode apresentar mensagens diferentes',
      'render.open':'Abrir Render e implementar','render.final':'Copie o URL público. Metrolist usa <code>wss://</code>; BitChord usa <code>https://</code>; Mochy aceita o URL com ou sem <code>https://</code> e <code>/l2g</code>.',
      'release.kicker':'GUIA DE DESCARGA','release.title':'Escolha o ficheiro certo','release.intro':'O nome do ficheiro costuma indicar a plataforma e a arquitetura. Confirme o que o seu dispositivo suporta antes de instalar.',
      'release.arm64.title':'Android · ARM de 64 bits','release.arm64.body':'Para a maioria dos telemóveis e tablets Android recentes.','release.armv7.title':'Android · ARM de 32 bits','release.armv7.body':'Para dispositivos Android antigos ou que só suportam apps de 32 bits.',
      'release.x64.title':'Android · Intel/AMD de 64 bits','release.x64.body':'Para dispositivos Android x86_64 e emuladores. Algumas TV box usam esta arquitetura, mas os televisores variam.',
      'release.universal.title':'Possível APK universal','release.universal.body':'Se o APK não tiver sufixo de arquitetura e a versão oferecer uma única variante, normalmente suporta várias arquiteturas. Confirme as notas da versão.',
      'release.filename.title':'Leia o nome completo','release.filename.body':'Por exemplo, <code>desktop-linux-arm64…AppImage</code> é para Linux de computador, não um APK. <code>.dmg</code> costuma ser macOS; <code>.exe</code>, Windows.',
      'release.question':'Quer abrir as transferências oficiais de','release.question.end':'?','release.cancel':'Não, voltar','release.confirm':'Sim, levar-me até lá','release.close':'Fechar guia','release.trigger.title':'Guia de descargas',
      'release.metrolist.aria':'Abrir a guia de descargas do Metrolist','release.bitchord.aria':'Abrir a guia de descargas do BitChord','release.mochy.aria':'Abrir a guia de descargas do Mochy',
      'deploy.railway.level':'MODO INTERMÉDIO','deploy.railway.body':'Ligue o repositório e deixe o Railway construir o servidor. Confirme o volume persistente e as variáveis de ambiente.','deploy.railway.link':'Ver passos para Railway ↗',
      'deploy.vps.level':'MODO AVANÇADO','deploy.vps.body':'Para gerir o seu próprio servidor: configurar Docker ou o binário, armazenamento, proxy e serviço do sistema.','deploy.vps.link':'Ver guia técnico ↗',
      'deploy.manual':'Já usa Docker? Ver comandos','deploy.readme':'Mais detalhes e opções no README',
      'clients.label':'LIGUE AS SUAS APPS','clients.metro':'Use o URL literal com wss:// (a app não acrescenta caminho e rejeita URLs sem wss://); ws:// apenas em rede local. Funcionam wss://host e wss://host/ws: o Zynchro serve /ws, /ws/ e a raiz.','clients.bit':'Use o URL base HTTPS; a app acrescenta /healthz, /api/* e /ws/parties/* por conta própria. Abrir o URL base no navegador devolve um JSON de serviço com os três protocolos.','clients.mochy':'Adicione-a em Definições → Together; aceita o URL com ou sem https:// e /l2g, e verifica /l2g/health (protocol 1, mode rooms). Não envia foto nem handle; as capas têm de ser https://.','clients.beta':'Beta · 8 rondas de testes em dispositivos reais · 199 testes a passar · registo em AGENTS.md',
      'clients.rendernote.title':'NOTA · RENDER GRATUITO','clients.rendernote.body':'No plano gratuito do Render, o servidor pode demorar entre 30 e 50 segundos a responder após inatividade; não está avariado. Adormece ao fim de 15 minutos sem atividade. Com uma conta paga, os arranques e as suspensões deixam de ser notórios.',
      'base.label':'ORIGEM / CRÉDITOS','base.title':'Três origens.<br><em>Uma criação.</em>','base.intro':'O Zynchro partiu do metroserver, o servidor do Metrolist, como exemplo de arquitetura. Hoje corre com motor próprio e um modelo normalizado de salas: o lado Metrolist foi conservado e adaptado; BitChord e Mochy foram construídos aqui.','base.flow.aria':'Metrolist, BitChord e Mochy juntam-se no motor próprio do Zynchro',
      'base.source.core':'metroserver · ponto de partida','base.result.sub':'UM SERVIDOR · TRÊS PROTOCOLOS','base.result.status':'MOTOR PRÓPRIO',
      'base.credits':'QUEM O CRIOU','base.credits.meta':'01 PROJETO / 02 CONTRIBUTOS','base.colophon':'METROLIST × BITCHORD × MOCHY · IDEIA DE LENOXLKZ',
      'credit.lenox.role':'01 / GUIÃO','credit.lenox.meta':'IDEIA · DIREÇÃO','credit.lenox.body':'Guionista do projeto: define o conceito, o rumo e a história que une as três apps.','credit.lenox.sig':'GUIÃO / PLANO','credit.lenox.photo':'Foto de perfil GitHub de Lenoxlkz',
      'credit.glm.role':'02 / ARQUITETURA','credit.glm.meta':'SISTEMA · CONSTRUÇÃO','credit.glm.body':'Arquiteto do sistema: transforma o guião em estrutura, liga os protocolos e constrói a ponte.','credit.glm.sig':'ARQUITETO / CONSTRUTOR','credit.glm.logo':'Logótipo oficial Z.ai, da Zhipu AI',
      'footer.tagline':'Um servidor. Três protocolos. Uma sala.','footer.github':'Código aberto no GitHub ↗','footer.credit':'Página Pages criada com GPT-6 Luna x Lenoxlkz',
      'copy.success':'URL copiado. Cole-o no Render.','copy.fail':'Não foi possível copiar; mantenha o URL premido para o copiar.'
    },
    id: {
      'meta.title':'Zynchro — ruang bersama, tiga aplikasi','meta.description':'Zynchro menghubungkan Metrolist, BitChord, dan Mochy dalam ruang musik bersama melalui satu server Rust hibrida.',
      'language.label':'Bahasa halaman','language.auto':'Otomatis · wilayah','nav.deploy':'Penerapan','nav.quick':'Akses cepat',
      'menu.overline':'PETA SITUS','menu.title':'Mau ke mana?','menu.close':'Tutup akses cepat',
      'menu.how.title':'Bagaimana cara kerjanya?','menu.how.body':'Tiga protokol, satu ruang','menu.compat.title':'Kode bersama','menu.compat.body':'8 digit, 6 juga','menu.base.title':'Asal-usul & kredit','menu.base.body':'Dari contoh metroserver ke mesin sendiri',
      'menu.apps.title':'Hubungkan aplikasi','menu.apps.body':'Atur URL server ruang Anda','menu.foot':'Jembatan siap diseberangi.',
      'hero.eyebrow':'SERVER HIBRIDA · RUST','hero.title':'Tiga aplikasi.<br>Satu <em>ruang.</em>','hero.intro':'Musik tersinkron antara Metrolist, BitChord, dan Mochy, berbagi server dan momen yang sama.',
      'hero.deploy':'Mulai sekarang','hero.code':'Lihat kode','hero.note':'Tanpa mengubah aplikasi klien','hero.arttop':'01 / SATU INTI','hero.artaria':'Metrolist, BitChord, dan Mochy terhubung ke satu ruang bersama','hero.index':'TIGA PROTOKOL · ALUR DUA ARAH','hero.meet':'KENALI','hero.metrolist.aria':'Kenali Metrolist di repositori resmi aplikasinya','hero.bitchord.aria':'Kenali BitChord di repositori resmi aplikasinya','hero.mochy.aria':'Kenali Mochy di repositori resmi aplikasinya',
      'bridge.label':'JEMBATAN','bridge.title':'Satu inti.<br><span>Tiga protokol.</span>',      'bridge.body':'Yang benar-benar dijalankan Zynchro adalah mesin sendiri. Ruang di Zynchro hidup dalam model ternormalisasi milik kami — satu cara netral untuk mengatakan «ini antreannya, ini orang-orangnya, ini posisi lagunya» — yang tidak dituturkan secara asli oleh ketiga aplikasi. Di atas model itu kami membangun:',
      'bridge.list.metro':'<strong>sisi Metrolist</strong> — dipertahankan dari proyek asli dan disesuaikan agar berbicara dengan model kami, bukan dengan dirinya sendiri;',
      'bridge.list.bit':'<strong>sisi BitChord</strong> — dibangun di sini, agar cara BitChord sendiri berbicara (panggilan web dan pesan JSON-nya) mencapai ruang yang sama;',
      'bridge.list.mochy':'<strong>sisi Mochy</strong> — juga dibangun di sini, untuk protokol «listen 2gather»-nya;',
      'bridge.list.live':'<strong>terjemahan langsung di antara ketiganya</strong> — aplikasi mana pun dapat menjadi tuan rumah, aplikasi mana pun dapat bergabung, dan pergantian lagu yang disarankan dari aplikasi mana pun mencapai yang lain dalam bahasanya sendiri, di kedua arah;',
      'bridge.list.codes':'<strong>sistem kode ruang</strong> — satu keluarga kode 8 digit yang dapat diketik oleh ketiga aplikasi (bentuk pendek 6 digit untuk BitChord dan Mochy; menambahkan 00 ke bentuk 6 digit terakhir mengembalikan ke Metrolist, ke ruang yang sama)',
      'transport.label':'A / TRANSPORT','transport.title':'Satu port.<br>Satu ruang bersama.','transport.body':'Satu listener melayani ketiga adapter. Terjemahan dua arah menjaga anggota, pemutaran, dan antrean dalam satu status bersama, apa pun aplikasi yang dipakai.',
      'compat.label':'B / KODE BERSAMA','compat.title':'Delapan digit.<br>Enam juga.','compat.body':'Zynchro membuat kode kanonis 8 digit. Metrolist memakai semua 8; BitChord dan Mochy juga mengenali alias dari 6 digit pertama. Keduanya menunjuk ke ruang yang sama.','compat.note':'Sebaliknya, tambahkan 00 ke kode 6 digit dari BitChord atau Mochy untuk masuk melalui Metrolist; Zynchro tetap mengarahkannya ke ruang yang sama.','compat.canonical':'KANONIS · METROLIST','compat.alias':'ALIAS · BITCHORD + MOCHY',
      'deploy.label':'PENERAPAN','deploy.title':'Server Anda,<br><em>ruang Anda.</em>','deploy.intro':'Anda tidak perlu menguasai Rust atau menyiapkan server dari awal. Pilih cara yang cocok: Render untuk mulai dengan mudah, atau Railway dan VPS jika sudah berpengalaman.',
      'render.mode':'MODE MUDAH · RENDER','render.step0.title':'Pertama: siapkan akun Render','render.step0.body':'Jika belum punya, buat akun dan hubungkan akun GitHub. Itu satu-satunya prasyarat untuk memulai.',
      'render.step1.title':'Buat Web Service','render.step1.body':'Di Render, pilih <b>New + → Web Service</b>. Pilih opsi penerapan dari repositori Git.',
      'render.step2.title':'Tempel URL repositori','render.step2.body':'Salin URL ini lalu tempel di Render untuk menemukan proyek:','render.copy':'Salin','render.copied':'Tersalin',
      'render.step3.title':'Pilih Docker','render.step3.body':'Saat ditanya cara membangun, pilih Docker. Biarkan Render mendeteksi Dockerfile proyek.',
      'render.step4.title':'Periksa lalu buat layanan','render.step4.body':'Konfirmasi pengaturan: gunakan port 8080, tambahkan disk persisten di /data, atur DATABASE_FILE=/data/zynchro.db, lalu mulai penerapan. Pemeriksaan kesehatan ada di /healthz.',
      'render.step5.title':'Tunggu status “Live”, lalu salin URL','render.step5.body':'Render akan menampilkan progres. Setelah selesai, buka URL layanan dan gunakan di aplikasi.',
      'render.console.aria':'Contoh urutan penerapan Docker Web Service','render.console.live':'AKTIF','render.console.1':'Memeriksa commit terbaru di main','render.console.2':'Mendeteksi Dockerfile','render.console.3':'Membangun image server…','render.console.4':'Build selesai','render.console.5':'Menjalankan Web Service…','render.console.6':'Memeriksa /healthz','render.console.7':'Server Anda sudah aktif ✨','render.console.caption':'ILUSTRASI PROSES · Render mungkin menampilkan pesan berbeda',
      'render.open':'Buka Render dan terapkan','render.final':'Salin URL publik. Metrolist memakai <code>wss://</code>; BitChord memakai <code>https://</code>; Mochy menerima URL dengan atau tanpa <code>https://</code> dan <code>/l2g</code>.',
      'release.kicker':'PANDUAN UNDUHAN','release.title':'Pilih berkas yang sesuai','release.intro':'Nama berkas biasanya menunjukkan platform dan arsitektur CPU. Periksa dukungan perangkat sebelum memasang.',
      'release.arm64.title':'Android · ARM 64-bit','release.arm64.body':'Untuk sebagian besar ponsel dan tablet Android terbaru.','release.armv7.title':'Android · ARM 32-bit','release.armv7.body':'Untuk perangkat Android lama atau yang hanya mendukung aplikasi 32-bit.',
      'release.x64.title':'Android · Intel/AMD 64-bit','release.x64.body':'Untuk perangkat Android x86_64 dan emulator. Beberapa TV box menggunakannya, tetapi arsitektur TV berbeda-beda.',
      'release.universal.title':'Mungkin APK universal','release.universal.body':'Jika APK tidak memiliki akhiran ABI dan rilis hanya menyediakan satu varian, biasanya mendukung beberapa arsitektur. Periksa catatan rilisnya.',
      'release.filename.title':'Baca nama berkas lengkap','release.filename.body':'Contoh, <code>desktop-linux-arm64…AppImage</code> untuk Linux desktop, bukan APK. <code>.dmg</code> biasanya macOS; <code>.exe</code> untuk Windows.',
      'release.question':'Buka unduhan resmi untuk','release.question.end':'?','release.cancel':'Tidak, kembali','release.confirm':'Ya, antar saya ke sana','release.close':'Tutup panduan','release.trigger.title':'Panduan unduhan',
      'release.metrolist.aria':'Buka panduan unduhan Metrolist','release.bitchord.aria':'Buka panduan unduhan BitChord','release.mochy.aria':'Buka panduan unduhan Mochy',
      'deploy.railway.level':'TINGKAT MENENGAH','deploy.railway.body':'Hubungkan repo dan biarkan Railway membangun server. Periksa volume persisten dan variabel lingkungan.','deploy.railway.link':'Langkah Railway ↗',
      'deploy.vps.level':'TINGKAT LANJUT','deploy.vps.body':'Untuk mengelola server sendiri: siapkan Docker atau biner, penyimpanan, proxy, dan layanan sistem.','deploy.vps.link':'Panduan teknis ↗',
      'deploy.manual':'Sudah memakai Docker? Lihat perintah','deploy.readme':'Detail dan opsi lain di README',
      'clients.label':'HUBUNGKAN APLIKASI','clients.metro':'Gunakan URL literal dengan wss:// (aplikasi tidak menambahkan jalur dan menolak URL tanpa wss://); ws:// hanya di jaringan lokal. wss://host dan wss://host/ws sama-sama berfungsi: Zynchro melayani /ws, /ws/, dan root.','clients.bit':'Gunakan URL dasar HTTPS; aplikasi menambahkan /healthz, /api/*, dan /ws/parties/* sendiri. Membuka URL dasar di browser mengembalikan JSON info layanan dengan ketiga protokol.','clients.mochy':'Tambahkan di Pengaturan → Together; menerima URL dengan atau tanpa https:// dan /l2g, lalu memeriksa /l2g/health (protocol 1, mode rooms). Tidak mengirim foto atau handle; sampul harus https://.','clients.beta':'Beta · 8 putaran pengujian di perangkat nyata · 199 tes lulus · catatan di AGENTS.md',
      'clients.rendernote.title':'CATATAN · RENDER GRATIS','clients.rendernote.body':'Dengan Render gratis, server bisa memerlukan sekitar 30–50 detik untuk merespons setelah tidak aktif; server tidak rusak. Server tertidur setelah 15 menit tanpa aktivitas. Dengan paket berbayar, cold start dan tidur tidak lagi terasa.',
      'base.label':'ASAL-USUL / KREDIT','base.title':'Tiga asal.<br><em>Satu karya.</em>','base.intro':'Zynchro berawal dari metroserver, server Metrolist, sebagai contoh arsitektur. Kini berjalan dengan mesin sendiri dan model ruang ternormalisasi: sisi Metrolist dipertahankan dan diadaptasi; BitChord dan Mochy dibangun di sini.','base.flow.aria':'Metrolist, BitChord, dan Mochy bertemu di mesin Zynchro sendiri',
      'base.source.core':'metroserver · titik awal','base.result.sub':'SATU SERVER · TIGA PROTOKOL','base.result.status':'MESIN SENDIRI',
      'base.credits':'KREATOR PROYEK','base.credits.meta':'01 PROYEK / 02 KONTRIBUTOR','base.colophon':'METROLIST × BITCHORD × MOCHY · DIGAGAS OLEH LENOXLKZ',
      'credit.lenox.role':'01 / NASKAH','credit.lenox.meta':'IDE · ARAH','credit.lenox.body':'Penulis proyek: merumuskan konsep, arah, dan cerita yang menyatukan ketiga aplikasi.','credit.lenox.sig':'NASKAH / CETAK BIRU','credit.lenox.photo':'Foto profil GitHub Lenoxlkz',
      'credit.glm.role':'02 / ARSITEKTUR','credit.glm.meta':'SISTEM · PEMBANGUNAN','credit.glm.body':'Arsitek sistem: mengubah naskah menjadi struktur, menghubungkan protokol, dan membangun jembatan.','credit.glm.sig':'ARSITEK / PEMBANGUN','credit.glm.logo':'Logo resmi Z.ai dari Zhipu AI',
      'footer.tagline':'Satu server. Tiga protokol. Satu ruang.','footer.github':'Kode terbuka di GitHub ↗','footer.credit':'Situs Pages dibuat dengan GPT-6 Luna x Lenoxlkz',
      'copy.success':'URL tersalin. Tempelkan di Render.','copy.fail':'Tidak dapat menyalin; tekan lama URL untuk menyalinnya.'
    },
    ja: {
      'meta.title':'Zynchro — 3つのアプリ、共有ルーム','meta.description':'ZynchroはRust製のハイブリッドサーバーでMetrolist、BitChord、Mochyをつなぎ、音楽ルームを共有します。',
      'language.label':'ページの言語','language.auto':'自動 · 地域','nav.deploy':'デプロイ','nav.quick':'クイックアクセス',
      'menu.overline':'サイトマップ','menu.title':'どこへ進みますか？','menu.close':'クイックアクセスを閉じる',
      'menu.how.title':'仕組みを見る','menu.how.body':'3つのプロトコル、1つのルーム','menu.compat.title':'共有コード','menu.compat.body':'8桁、6桁も','menu.base.title':'起源と制作','menu.base.body':'metroserverの例から独自エンジンへ',
      'menu.apps.title':'アプリを接続','menu.apps.body':'ルームサーバーのURLを設定','menu.foot':'ブリッジを渡る準備ができました。',
      'hero.eyebrow':'ハイブリッドサーバー · RUST','hero.title':'3つのアプリ。<br>1つの<em>ルーム。</em>','hero.intro':'Metrolist、BitChord、Mochyの音楽を同じサーバーで同期し、同じ瞬間を共有します。',
      'hero.deploy':'デプロイを始める','hero.code':'コードを見る','hero.note':'クライアントの変更は不要','hero.arttop':'01 / ひとつのコア','hero.artaria':'Metrolist、BitChord、Mochyが共有ルームに接続します','hero.index':'3つのプロトコル · 双方向の流れ','hero.meet':'アプリを知る','hero.metrolist.aria':'Metrolist公式アプリのリポジトリを見る','hero.bitchord.aria':'BitChord公式アプリのリポジトリを見る','hero.mochy.aria':'Mochy公式アプリのリポジトリを見る',
      'bridge.label':'ブリッジ','bridge.title':'ひとつのコア。<br><span>3つのプロトコル。</span>',      'bridge.body':'Zynchroが実際に動かしているのは独自エンジンです。Zynchroのルームは独自の正規化モデルに住んでいます——「これがキュー、これが人々、曲はここを流れる」と言うための単一のニュートラルな形で、どのアプリもネイティブには話しません。そのモデルの上に構築したのは：',
      'bridge.list.metro':'<strong>Metrolist側</strong> — 元プロジェクトから引き継ぎ、自分自身とではなく私たちのモデルと話すよう適応させたもの。',
      'bridge.list.bit':'<strong>BitChord側</strong> — ここで構築し、BitChord自身の話し方（ウェブ呼び出しとJSONメッセージ）が同じルームに届くようにしたもの。',
      'bridge.list.mochy':'<strong>Mochy側</strong> — 同じくここで構築し、その「listen 2gather」プロトコルに対応させたもの。',
      'bridge.list.live':'<strong>3アプリ間のライブ翻訳</strong> — どのアプリもホストになり、どのアプリも参加でき、どのアプリからの曲変更の提案も、双方向で他のアプリにそれぞれの言語で届きます。',
      'bridge.list.codes':'<strong>ルームコードの仕組み</strong> — 3アプリが入力できる8桁コードの一族（BitChordとMochy向けの6桁短縮形。6桁の末尾に00を足すとMetrolistの同じルームに戻る）',
      'transport.label':'A / 通信','transport.title':'ひとつのポート。<br>共有ルーム。','transport.body':'ひとつのリスナーで3つのアダプターを提供します。双方向変換により、どのアプリからでもメンバー、再生、キューを同じ状態に保ちます。',
      'compat.label':'B / 共通コード','compat.title':'8桁。<br>6桁も。','compat.body':'Zynchroは8桁の正規コードを生成します。Metrolistは8桁、BitChordとMochyは先頭6桁の別名も認識し、同じルームに接続します。','compat.note':'BitChordまたはMochyの6桁コードからMetrolistに入る場合は末尾に00を追加します。Zynchroが同じルームとして解決します。','compat.canonical':'正規コード · METROLIST','compat.alias':'別名 · BITCHORD + MOCHY',
      'deploy.label':'デプロイ','deploy.title':'あなたのサーバー、<br><em>あなたのルーム。</em>','deploy.intro':'Rustの知識やサーバーの一からの構築は不要です。手軽なRender、または慣れている方向けのRailwayやVPSから選べます。',
      'render.mode':'かんたん · RENDER','render.step0.title':'まずRenderアカウントを用意','render.step0.body':'まだない場合は作成し、GitHubアカウントを接続します。始める前に必要なのはこれだけです。',
      'render.step1.title':'Web Serviceを作成','render.step1.body':'Renderで<b>New + → Web Service</b>を選び、Gitリポジトリからデプロイする項目を選択します。',
      'render.step2.title':'リポジトリURLを貼り付け','render.step2.body':'このURLをコピーしてRenderに貼り付け、プロジェクトを指定します：','render.copy':'コピー','render.copied':'コピー済み',
      'render.step3.title':'Dockerを選択','render.step3.body':'ビルド方法を聞かれたらDockerを選びます。RenderにプロジェクトのDockerfileを検出させます。',
      'render.step4.title':'確認してサービスを作成','render.step4.body':'設定を確認します。ポート8080を使い、/dataに永続ディスクを追加し、DATABASE_FILE=/data/zynchro.dbを設定してデプロイを開始します。ヘルスチェックは/healthzです。',
      'render.step5.title':'“Live”を待ってURLをコピー','render.step5.body':'Renderに進行状況が表示されます。完了したらサービスURLを開き、アプリで使います。',
      'render.console.aria':'Docker Web Serviceのデプロイ順序の例','render.console.live':'稼働中','render.console.1':'mainの最新コミットを確認中','render.console.2':'Dockerfileを検出中','render.console.3':'サーバーイメージをビルド中…','render.console.4':'ビルド完了','render.console.5':'Web Serviceを起動中…','render.console.6':'/healthzを確認中','render.console.7':'サーバーが稼働しました ✨','render.console.caption':'イメージ例 · Renderの表示内容は異なる場合があります',
      'render.open':'Renderを開いてデプロイ','render.final':'公開URLをコピーします。Metrolistは<code>wss://</code>、BitChordは<code>https://</code>を使用。Mochyは<code>https://</code>と<code>/l2g</code>の有無を問わず受け付けます。',
      'release.kicker':'ダウンロードガイド','release.title':'端末に合うファイルを選ぶ','release.intro':'ファイル名にはプラットフォームやCPUアーキテクチャが含まれることがあります。インストール前に端末の対応状況を確認してください。',
      'release.arm64.title':'Android · 64ビット ARM','release.arm64.body':'多くの新しいAndroidスマートフォンやタブレット向けです。','release.armv7.title':'Android · 32ビット ARM','release.armv7.body':'古いAndroid端末や32ビットアプリのみ対応する端末向けです。',
      'release.x64.title':'Android · 64ビット Intel/AMD','release.x64.body':'x86_64のAndroid端末やエミュレーター向けです。一部のTVボックスも使いますが、テレビの構成は機種ごとに異なります。',
      'release.universal.title':'ユニバーサルAPKの可能性','release.universal.body':'APKにABIの末尾表記がなく、リリースに1種類だけある場合は、複数の構成に対応することが多いです。リリースノートも確認してください。',
      'release.filename.title':'ファイル名全体を確認','release.filename.body':'例：<code>desktop-linux-arm64…AppImage</code>はLinuxデスクトップ用で、APKではありません。<code>.dmg</code>は通常macOS、<code>.exe</code>はWindowsです。',
      'release.question':'次のアプリの公式ダウンロードページを開きますか','release.question.end':'？','release.cancel':'いいえ、戻る','release.confirm':'はい、移動する','release.close':'ガイドを閉じる','release.trigger.title':'ダウンロードガイド',
      'release.metrolist.aria':'Metrolistのダウンロードガイドを開く','release.bitchord.aria':'BitChordのダウンロードガイドを開く','release.mochy.aria':'Mochyのダウンロードガイドを開く',
      'deploy.railway.level':'中級','deploy.railway.body':'リポジトリを接続してRailwayにビルドさせます。永続ボリュームと環境変数を確認してください。','deploy.railway.link':'Railwayの手順 ↗',
      'deploy.vps.level':'上級','deploy.vps.body':'自分のサーバーを管理する方向け。Dockerまたはバイナリ、ストレージ、プロキシ、システムサービスを設定します。','deploy.vps.link':'技術ガイド ↗',
      'deploy.manual':'Dockerを使っていますか？コマンドを見る','deploy.readme':'READMEで詳細と他の方法を見る',
      'clients.label':'アプリを接続','clients.metro':'wss://のURLをそのまま指定します（アプリはパスを追加せず、wss://のないURLは拒否します）。ws://はローカルネットワーク専用です。wss://hostとwss://host/wsのどちらも使え、Zynchroは/ws、/ws/、ルートで待ち受けます。','clients.bit':'HTTPSのベースURLを指定します。/healthz、/api/*、/ws/parties/*はアプリが追加します。ベースURLをブラウザで開くと、3プロトコルの情報を返すサービスのJSONが表示されます。','clients.mochy':'設定 → Togetherで追加します。https://と/l2gの有無を問わず受け付け、/l2g/health（protocol 1、mode rooms）を確認します。写真やハンドルは送信されず、カバーはhttps://である必要があります。','clients.beta':'ベータ版 · 実機で8ラウンドのテストを実施 · 199件のテストが成功 · 記録はAGENTS.md',
      'clients.rendernote.title':'注記 · Render無料プラン','clients.rendernote.body':'Renderの無料プランでは、一定時間使われなかった後の初回応答に30〜50秒かかることがあります。故障ではありません。15分間操作がないとスリープします。有料プランでは、起動やスリープの待ち時間は目立たなくなります。',
      'base.label':'起源 / クレジット','base.title':'3つの起点。<br><em>ひとつの作品。</em>','base.intro':'ZynchroはMetrolistのサーバーであるmetroserverをアーキテクチャの例として出発しました。現在は独自エンジンと正規化されたルームモデルで動作します。Metrolist側は元プロジェクトから引き継いで適応し、BitChordとMochy側はここで構築しました。','base.flow.aria':'Metrolist、BitChord、MochyがZynchro独自のエンジンでつながります',
      'base.source.core':'metroserver · 出発点','base.result.sub':'1つのサーバー · 3つのプロトコル','base.result.status':'独自エンジン',
      'base.credits':'制作メンバー','base.credits.meta':'1つのプロジェクト / 2つの貢献','base.colophon':'METROLIST × BITCHORD × MOCHY · 構想：LENOXLKZ',
      'credit.lenox.role':'01 / 脚本','credit.lenox.meta':'アイデア · 方向性','credit.lenox.body':'プロジェクトの脚本家。3つのアプリを結ぶコンセプト、方向性、ストーリーを定めます。','credit.lenox.sig':'脚本 / 設計図','credit.lenox.photo':'LenoxlkzのGitHubプロフィール写真',
      'credit.glm.role':'02 / アーキテクチャ','credit.glm.meta':'システム · 構築','credit.glm.body':'システムアーキテクト。脚本を構造にし、プロトコルをつなぎ、ブリッジを築きます。','credit.glm.sig':'設計 / 構築','credit.glm.logo':'Zhipu AIのZ.ai公式ロゴ',
      'footer.tagline':'ひとつのサーバー。3つのプロトコル。ひとつのルーム。','footer.github':'GitHubで公開中 ↗','footer.credit':'GPT-6 Luna x Lenoxlkzが制作したPagesサイト',
      'copy.success':'URLをコピーしました。Renderに貼り付けてください。','copy.fail':'コピーできません。URLを長押ししてコピーしてください。'
    },
    'zh-Hans': {
      'meta.title':'Zynchro — 三个应用，一个共享房间','meta.description':'Zynchro通过一个Rust混合协议服务器连接Metrolist、BitChord与Mochy，共享音乐房间。',
      'language.label':'页面语言','language.auto':'自动 · 地区','nav.deploy':'部署','nav.quick':'快速导航',
      'menu.overline':'网站导航','menu.title':'接下来去哪？','menu.close':'关闭快速导航',
      'menu.how.title':'它如何运作？','menu.how.body':'三种协议，一个房间','menu.compat.title':'共享代码','menu.compat.body':'8位，6位也行','menu.base.title':'起源与创作','menu.base.body':'从metroserver示例到自研引擎',
      'menu.apps.title':'连接你的应用','menu.apps.body':'设置房间服务器地址','menu.foot':'桥梁已准备好，可以出发。',
      'hero.eyebrow':'混合协议服务器 · RUST','hero.title':'三个应用。<br>一个<em>房间。</em>','hero.intro':'Metrolist、BitChord与Mochy同步播放，共享同一台服务器与同一时刻。',
      'hero.deploy':'开始部署','hero.code':'查看代码','hero.note':'无需修改客户端','hero.arttop':'01 / 一个核心','hero.artaria':'Metrolist、BitChord与Mochy连接到同一个共享房间','hero.index':'三种协议 · 双向传递','hero.meet':'认识一下','hero.metrolist.aria':'前往Metrolist官方应用仓库','hero.bitchord.aria':'前往BitChord官方应用仓库','hero.mochy.aria':'前往Mochy官方应用仓库',
      'bridge.label':'连接桥','bridge.title':'一个核心。<br><span>三种协议。</span>',      'bridge.body':'Zynchro真正运行的是自研引擎。Zynchro的房间存在于我们自己的标准化模型中——一种中立的说法：“这是队列，这些是人，歌曲在这里播放”——三种应用都不会原生使用这种模型。在这个模型之上，我们构建了：',
      'bridge.list.metro':'<strong>Metrolist端</strong> — 保留自原项目并经过改造，让它与我们的模型对话，而不是与自己对话；',
      'bridge.list.bit':'<strong>BitChord端</strong> — 在这里构建，让BitChord自己的表达方式（其网页调用与JSON消息）抵达同一批房间；',
      'bridge.list.mochy':'<strong>Mochy端</strong> — 同样在这里构建，用于其“listen 2gather”协议；',
      'bridge.list.live':'<strong>三者之间的实时翻译</strong> — 任何应用都能当房主，任何应用都能加入，任何应用发起的切歌建议都会以其他应用各自的语言到达，双向同步；',
      'bridge.list.codes':'<strong>房间代码系统</strong> — 一族三种应用都能输入的8位代码（BitChord与Mochy使用6位短码；在最终6位后加上00即可回到Metrolist的同一房间）',
      'transport.label':'A / 传输','transport.title':'一个端口。<br>一个共享房间。','transport.body':'一个监听器同时服务三个适配器。无论使用哪个应用，成员、播放状态和队列都会通过双向转换保持一致。',
      'compat.label':'B / 共用房间码','compat.title':'八位数字。<br>六位也可以。','compat.body':'Zynchro生成8位规范码。Metrolist使用完整8位；BitChord和Mochy也识别前6位组成的别名，这些代码都指向同一个房间。','compat.note':'反向加入时，在BitChord或Mochy的6位码后加00即可进入Metrolist；Zynchro会解析到同一房间。','compat.canonical':'规范码 · METROLIST','compat.alias':'别名 · BITCHORD + MOCHY',
      'deploy.label':'部署','deploy.title':'你的服务器，<br><em>你的房间。</em>','deploy.intro':'无需掌握Rust，也不用从零搭建服务器。可以选简单的Render，或选择适合有经验用户的Railway与VPS。',
      'render.mode':'简单模式 · RENDER','render.step0.title':'第一步：准备Render账号','render.step0.body':'如果还没有账号，请先注册并连接GitHub。这是开始前唯一的准备事项。',
      'render.step1.title':'创建Web Service','render.step1.body':'在Render中选择<b>New + → Web Service</b>，然后选择从Git仓库部署。',
      'render.step2.title':'粘贴仓库地址','render.step2.body':'复制下面的地址并粘贴到Render，以找到项目：','render.copy':'复制','render.copied':'已复制',
      'render.step3.title':'选择Docker','render.step3.body':'询问构建方式时选择Docker，让Render自动检测项目中的Dockerfile。',
      'render.step4.title':'检查并创建服务','render.step4.body':'确认设置：使用端口8080，在/data添加持久磁盘，设置DATABASE_FILE=/data/zynchro.db，然后开始部署。健康检查路径为/healthz。',
      'render.step5.title':'等待“Live”并复制地址','render.step5.body':'Render会显示部署进度。完成后打开服务地址，并在应用中使用。',
      'render.console.aria':'Docker Web Service部署步骤示意','render.console.live':'运行中','render.console.1':'正在检查main分支的最新提交','render.console.2':'正在检测Dockerfile','render.console.3':'正在构建服务器镜像…','render.console.4':'构建完成','render.console.5':'正在启动Web Service…','render.console.6':'正在检查/healthz','render.console.7':'服务器已上线 ✨','render.console.caption':'流程示意 · Render显示的消息可能不同',
      'render.open':'打开Render并部署','render.final':'复制公开地址。Metrolist使用<code>wss://</code>；BitChord使用<code>https://</code>；Mochy接受带或不带<code>https://</code>和<code>/l2g</code>的服务器地址。',
      'release.kicker':'下载指南','release.title':'选择适合设备的文件','release.intro':'文件名通常会标明平台和处理器架构。安装前先确认设备支持哪种版本。',
      'release.arm64.title':'Android · 64位 ARM','release.arm64.body':'适用于大多数较新的 Android 手机和平板。','release.armv7.title':'Android · 32位 ARM','release.armv7.body':'适用于较旧的 Android 设备，或仅支持 32 位应用的设备。',
      'release.x64.title':'Android · 64位 Intel/AMD','release.x64.body':'适用于 x86_64 Android 设备和模拟器；部分电视盒使用此架构，但不同电视设备可能不同。',
      'release.universal.title':'可能是通用 APK','release.universal.body':'如果 APK 没有 ABI 后缀，且该版本只提供一个变体，通常可适配多种架构。请再查看该版本说明。',
      'release.filename.title':'看完整文件名','release.filename.body':'例如 <code>desktop-linux-arm64…AppImage</code> 是 Linux 桌面版，不是 APK。<code>.dmg</code> 通常是 macOS；<code>.exe</code> 是 Windows。',
      'release.question':'要打开以下应用的官方下载页吗','release.question.end':'？','release.cancel':'不，返回','release.confirm':'好，带我过去','release.close':'关闭指南','release.trigger.title':'下载指南',
      'release.metrolist.aria':'打开 Metrolist 下载指南','release.bitchord.aria':'打开 BitChord 下载指南','release.mochy.aria':'打开 Mochy 下载指南',
      'deploy.railway.level':'中级模式','deploy.railway.body':'连接仓库并让Railway构建服务器。请检查持久化卷和环境变量。','deploy.railway.link':'查看Railway步骤 ↗',
      'deploy.vps.level':'高级模式','deploy.vps.body':'适合自行管理服务器：配置Docker或二进制文件、存储、代理和系统服务。','deploy.vps.link':'查看技术指南 ↗',
      'deploy.manual':'已经在用Docker？查看命令','deploy.readme':'README中的详情与其他选项',
      'clients.label':'连接应用','clients.metro':'请原样填写带wss://的地址（应用不会添加路径，并拒绝不带wss://的地址）；ws://仅限本地网络。wss://host与wss://host/ws均可使用：Zynchro在/ws、/ws/与根路径提供WebSocket。','clients.bit':'请填写HTTPS基础地址；应用会自行添加/healthz、/api/*与/ws/parties/*。在浏览器打开基础地址会返回列出三种协议的服务信息JSON。','clients.mochy':'在“设置 → Together”中添加；地址可带或不带https://与/l2g，应用会检查/l2g/health（protocol 1，mode rooms）。应用不发送个人头像或用户名，封面必须是https://地址。','clients.beta':'测试版 · 已在真实设备上进行8轮测试 · 199项测试全部通过 · 记录见AGENTS.md',
      'clients.rendernote.title':'提示 · Render免费套餐','clients.rendernote.body':'使用Render免费套餐时，服务器在闲置后可能需要30–50秒才能响应，并不是发生故障。闲置15分钟后会休眠。使用付费套餐后，启动和休眠将不再明显。',
      'base.label':'起源 / 创作者','base.title':'三个起点。<br><em>一个作品。</em>','base.intro':'Zynchro从Metrolist的服务器metroserver出发，将其作为架构示例。如今它运行在自研引擎和标准化房间模型之上：Metrolist一侧保留自原项目并加以适配，BitChord与Mochy两侧则在这里构建。','base.flow.aria':'Metrolist、BitChord与Mochy汇聚于Zynchro自研引擎',
      'base.source.core':'metroserver · 起点','base.result.sub':'一个服务器 · 三种协议','base.result.status':'自研引擎',
      'base.credits':'创作团队','base.credits.meta':'一个项目 / 两份贡献','base.colophon':'METROLIST × BITCHORD × MOCHY · 构想：LENOXLKZ',
      'credit.lenox.role':'01 / 编剧','credit.lenox.meta':'创意 · 方向','credit.lenox.body':'项目编剧：确定概念、方向与故事，将三个应用连接起来。','credit.lenox.sig':'脚本 / 蓝图','credit.lenox.photo':'Lenoxlkz 的 GitHub 头像',
      'credit.glm.role':'02 / 架构','credit.glm.meta':'系统 · 建造','credit.glm.body':'系统架构师：将脚本转化为结构，连接协议并搭建桥梁。','credit.glm.sig':'架构 / 建造','credit.glm.logo':'智谱 AI 官方 Z.ai 标志',
      'footer.tagline':'一个服务器。三种协议。一个房间。','footer.github':'GitHub开源项目 ↗','footer.credit':'由GPT-6 Luna x Lenoxlkz制作的Pages页面',
      'copy.success':'地址已复制，请粘贴到Render。','copy.fail':'无法复制，请长按地址进行复制。'
    },
    'zh-Hant': {
      'meta.title':'Zynchro — 三個應用程式，一個共享房間','meta.description':'Zynchro透過一個Rust混合協定伺服器連接Metrolist、BitChord與Mochy，共享音樂房間。',
      'language.label':'頁面語言','language.auto':'自動 · 地區','nav.deploy':'部署','nav.quick':'快速導覽',
      'menu.overline':'網站導覽','menu.title':'接下來去哪裡？','menu.close':'關閉快速導覽',
      'menu.how.title':'如何運作？','menu.how.body':'三種協定，一個房間','menu.compat.title':'共用代碼','menu.compat.body':'8位，6位也行','menu.base.title':'起源與創作','menu.base.body':'從metroserver示例到自研引擎',
      'menu.apps.title':'連接你的應用程式','menu.apps.body':'設定房間伺服器網址','menu.foot':'橋樑已準備好，可以出發。',
      'hero.eyebrow':'混合協定伺服器 · RUST','hero.title':'三個應用程式。<br>一個<em>房間。</em>','hero.intro':'Metrolist、BitChord與Mochy同步播放，共享同一台伺服器與同一時刻。',
      'hero.deploy':'開始部署','hero.code':'查看程式碼','hero.note':'無需修改用戶端','hero.arttop':'01 / 一個核心','hero.artaria':'Metrolist、BitChord與Mochy連接到同一個共享房間','hero.index':'三種協定 · 雙向傳遞','hero.meet':'認識一下','hero.metrolist.aria':'前往Metrolist官方應用程式儲存庫','hero.bitchord.aria':'前往BitChord官方應用程式儲存庫','hero.mochy.aria':'前往Mochy官方應用程式儲存庫',
      'bridge.label':'連接橋','bridge.title':'一個核心。<br><span>三種協定。</span>',      'bridge.body':'Zynchro真正運行的是自研引擎。Zynchro的房間存在於我們自己的標準化模型中——一種中立的說法：「這是佇列，這些是人，歌曲在這裡播放」——三種應用程式都不會原生使用這種模型。在這個模型之上，我們建構了：',
      'bridge.list.metro':'<strong>Metrolist端</strong> — 保留自原專案並經過改造，讓它與我們的模型對話，而不是與自己對話；',
      'bridge.list.bit':'<strong>BitChord端</strong> — 在這裡建構，讓BitChord自己的表達方式（其網頁呼叫與JSON訊息）抵達同一批房間；',
      'bridge.list.mochy':'<strong>Mochy端</strong> — 同樣在這裡建構，用於其「listen 2gather」協定；',
      'bridge.list.live':'<strong>三者之間的即時翻譯</strong> — 任何應用程式都能當房主，任何應用程式都能加入，任何應用程式發起的切歌建議都會以其他應用程式各自的語言到達，雙向同步；',
      'bridge.list.codes':'<strong>房間代碼系統</strong> — 一族三種應用程式都能輸入的8位代碼（BitChord與Mochy使用6位短碼；在最終6位後加上00即可回到Metrolist的同一房間）',
      'transport.label':'A / 傳輸','transport.title':'一個連接埠。<br>一個共享房間。','transport.body':'一個監聽器同時服務三個介接器。無論使用哪個應用程式，成員、播放狀態與佇列都會透過雙向轉換保持一致。',
      'compat.label':'B / 共用房間碼','compat.title':'八位數字。<br>六位也可以。','compat.body':'Zynchro產生8位標準碼。Metrolist使用完整8位；BitChord與Mochy也會辨識前6位組成的別名，這些代碼都指向同一個房間。','compat.note':'反向加入時，在BitChord或Mochy的6位碼後加00即可進入Metrolist；Zynchro會解析到同一個房間。','compat.canonical':'標準碼 · METROLIST','compat.alias':'別名 · BITCHORD + MOCHY',
      'deploy.label':'部署','deploy.title':'你的伺服器，<br><em>你的房間。</em>','deploy.intro':'不需要熟悉Rust，也不用從頭架設伺服器。可以選簡單的Render，或選擇適合有經驗使用者的Railway與VPS。',
      'render.mode':'簡單模式 · RENDER','render.step0.title':'第一步：準備Render帳號','render.step0.body':'如果還沒有帳號，請先註冊並連結GitHub。這是開始前唯一的準備事項。',
      'render.step1.title':'建立Web Service','render.step1.body':'在Render中選擇<b>New + → Web Service</b>，再選擇從Git儲存庫部署。',
      'render.step2.title':'貼上儲存庫網址','render.step2.body':'複製以下網址並貼到Render，以找到專案：','render.copy':'複製','render.copied':'已複製',
      'render.step3.title':'選擇Docker','render.step3.body':'詢問建置方式時選擇Docker，讓Render自動偵測專案中的Dockerfile。',
      'render.step4.title':'檢查並建立服務','render.step4.body':'確認設定：使用連接埠8080，在/data加入持續性磁碟，設定DATABASE_FILE=/data/zynchro.db，然後開始部署。健康檢查路徑為/healthz。',
      'render.step5.title':'等待「Live」並複製網址','render.step5.body':'Render會顯示部署進度。完成後開啟服務網址，並在應用程式中使用。',
      'render.console.aria':'Docker Web Service部署步驟示意','render.console.live':'執行中','render.console.1':'正在檢查main分支的最新提交','render.console.2':'正在偵測Dockerfile','render.console.3':'正在建置伺服器映像…','render.console.4':'建置完成','render.console.5':'正在啟動Web Service…','render.console.6':'正在檢查/healthz','render.console.7':'伺服器已上線 ✨','render.console.caption':'流程示意 · Render顯示的訊息可能不同',
      'render.open':'開啟Render並部署','render.final':'複製公開網址。Metrolist使用<code>wss://</code>；BitChord使用<code>https://</code>；Mochy接受帶或不帶<code>https://</code>與<code>/l2g</code>的伺服器網址。',
      'release.kicker':'下載指南','release.title':'選擇適合裝置的檔案','release.intro':'檔名通常會標示平台與處理器架構。安裝前先確認裝置支援哪種版本。',
      'release.arm64.title':'Android · 64位元 ARM','release.arm64.body':'適用於大多數較新的 Android 手機與平板。','release.armv7.title':'Android · 32位元 ARM','release.armv7.body':'適用於較舊的 Android 裝置，或僅支援 32 位元應用程式的裝置。',
      'release.x64.title':'Android · 64位元 Intel/AMD','release.x64.body':'適用於 x86_64 Android 裝置與模擬器；部分電視盒使用此架構，但不同電視裝置可能不同。',
      'release.universal.title':'可能是通用 APK','release.universal.body':'如果 APK 沒有 ABI 後綴，且該版本只提供一個變體，通常可支援多種架構。請再查看該版本說明。',
      'release.filename.title':'查看完整檔名','release.filename.body':'例如 <code>desktop-linux-arm64…AppImage</code> 是 Linux 桌面版，不是 APK。<code>.dmg</code> 通常是 macOS；<code>.exe</code> 是 Windows。',
      'release.question':'要開啟以下應用程式的官方下載頁嗎','release.question.end':'？','release.cancel':'不要，返回','release.confirm':'好，帶我前往','release.close':'關閉指南','release.trigger.title':'下載指南',
      'release.metrolist.aria':'開啟 Metrolist 下載指南','release.bitchord.aria':'開啟 BitChord 下載指南','release.mochy.aria':'開啟 Mochy 下載指南',
      'deploy.railway.level':'中階模式','deploy.railway.body':'連結儲存庫並讓Railway建置伺服器。請檢查持續性磁碟區與環境變數。','deploy.railway.link':'查看Railway步驟 ↗',
      'deploy.vps.level':'進階模式','deploy.vps.body':'適合自行管理伺服器：設定Docker或執行檔、儲存空間、Proxy與系統服務。','deploy.vps.link':'查看技術指南 ↗',
      'deploy.manual':'已在使用Docker？查看指令','deploy.readme':'README中的詳細資訊與其他選項',
      'clients.label':'連接應用程式','clients.metro':'請原樣填寫帶wss://的位址（應用程式不會加入路徑，並拒絕不帶wss://的位址）；ws://僅限本機網路。wss://host與wss://host/ws皆可使用：Zynchro在/ws、/ws/與根路徑提供WebSocket。','clients.bit':'請填寫HTTPS基礎位址；應用程式會自行加入/healthz、/api/*與/ws/parties/*。在瀏覽器開啟基礎位址會回傳列出三種協定的服務資訊JSON。','clients.mochy':'在「設定 → Together」中加入；位址可帶或不帶https://與/l2g，應用程式會檢查/l2g/health（protocol 1，mode rooms）。應用程式不傳送個人頭像或使用者名稱，封面必須是https://位址。','clients.beta':'測試版 · 已在真實裝置上進行8輪測試 · 199項測試全部通過 · 記錄見AGENTS.md',
      'clients.rendernote.title':'提示 · Render免費方案','clients.rendernote.body':'使用Render免費方案時，伺服器在閒置後可能需要30–50秒才能回應，並不是發生故障。閒置15分鐘後會休眠。使用付費方案後，啟動與休眠將不再明顯。',
      'base.label':'起源 / 創作者','base.title':'三個起點。<br><em>一個作品。</em>','base.intro':'Zynchro從Metrolist的伺服器metroserver出發，將其作為架構示例。如今它運行在自研引擎與標準化房間模型之上：Metrolist一側保留自原專案並加以適配，BitChord與Mochy兩側則在這裡建構。','base.flow.aria':'Metrolist、BitChord與Mochy匯聚於Zynchro自研引擎',
      'base.source.core':'metroserver · 起點','base.result.sub':'一個伺服器 · 三種協定','base.result.status':'自研引擎',
      'base.credits':'創作團隊','base.credits.meta':'一個專案 / 兩份貢獻','base.colophon':'METROLIST × BITCHORD × MOCHY · 構想：LENOXLKZ',
      'credit.lenox.role':'01 / 編劇','credit.lenox.meta':'創意 · 方向','credit.lenox.body':'專案編劇：確立概念、方向與故事，串連三個應用程式。','credit.lenox.sig':'腳本 / 藍圖','credit.lenox.photo':'Lenoxlkz 的 GitHub 個人頭像',
      'credit.glm.role':'02 / 架構','credit.glm.meta':'系統 · 建造','credit.glm.body':'系統架構師：將腳本轉化為結構，連接協定並搭建橋樑。','credit.glm.sig':'架構 / 建造','credit.glm.logo':'智譜 AI 官方 Z.ai 標誌',
      'footer.tagline':'一個伺服器。三種協定。一個房間。','footer.github':'GitHub開放原始碼 ↗','footer.credit':'由GPT-6 Luna x Lenoxlkz製作的Pages頁面',
      'copy.success':'網址已複製，請貼到Render。','copy.fail':'無法複製，請長按網址進行複製。'
    }
  };

  const latinAmerica = new Set(['AR','BO','BR','CL','CO','CR','CU','DO','EC','SV','GT','HN','MX','NI','PA','PY','PE','PR','UY','VE','BZ']);
  const europe = new Set(['AL','AD','AT','BY','BE','BA','BG','HR','CY','CZ','DK','EE','FI','FR','DE','GR','HU','IS','IE','IT','XK','LV','LI','LT','LU','MT','MD','MC','ME','NL','MK','NO','PL','PT','RO','RU','SM','RS','SK','SI','ES','SE','CH','TR','UA','GB','VA','FO','GI','IM','JE','GG','AX']);
  const asia = new Set(['AF','AM','AZ','BH','BD','BT','BN','KH','CN','GE','HK','IN','ID','IR','IQ','IL','JP','JO','KZ','KP','KR','KW','KG','LA','LB','MO','MY','MV','MN','MM','NP','OM','PK','PS','PH','QA','SA','SG','LK','SY','TW','TJ','TH','TL','TM','AE','UZ','VN','YE']);
  const languageNames = { es:'ES', en:'EN', pt:'PT', id:'ID', ja:'JA', 'zh-Hans':'简', 'zh-Hant':'繁' };

  function readLocales() {
    const raw = [...(navigator.languages || []), navigator.language || 'en-US'];
    return raw.map((tag) => {
      try {
        const locale = new Intl.Locale(tag);
        return { tag, base: locale.language.toLowerCase(), region: locale.region || '', inferred: locale.maximize().region || '' };
      } catch { return { tag, base: 'en', region: '' }; }
    });
  }

  const locales = readLocales();
  let primaryRegion = locales[0]?.region || locales[0]?.inferred || '';
  const preferred = locales.map((locale) => locale.base);
  const languagesInOrder = (choices) => choices.find((language) => preferred.includes(language));
  let timeZone = '';
  try { timeZone = Intl.DateTimeFormat().resolvedOptions().timeZone || ''; } catch { /* Browser locale remains the fallback. */ }
  const zone = timeZone.split('/').slice(1).join('/');
  let timeZoneRegion = '';
  if (timeZone.startsWith('Europe/')) timeZoneRegion = 'GB';
  else if (timeZone.startsWith('Asia/')) {
    if (/Tokyo/.test(zone)) timeZoneRegion = 'JP';
    else if (/Taipei/.test(zone)) timeZoneRegion = 'TW';
    else if (/Hong_Kong/.test(zone)) timeZoneRegion = 'HK';
    else if (/Macau/.test(zone)) timeZoneRegion = 'MO';
    else if (/Jakarta|Pontianak|Makassar|Jayapura/.test(zone)) timeZoneRegion = 'ID';
    else timeZoneRegion = 'SG';
  } else if (timeZone.startsWith('America/')) {
    if (/^(Los_Angeles|Denver|Chicago|New_York|Phoenix|Anchorage|Adak|Detroit|Boise|Indiana|Kentucky|North_Dakota|Sitka|Juneau|Nome|Honolulu|Menominee|Navajo|Yakutat|Metlakatla)/.test(zone)) timeZoneRegion = 'US';
    else if (/^(Toronto|Vancouver|Winnipeg|Edmonton|Halifax|Montreal|St_Johns|Regina|Whitehorse|Yellowknife|Iqaluit|Resolute|Swift_Current|Dawson|Fort_Nelson)/.test(zone)) timeZoneRegion = 'CA';
    else if (/^(Mexico|Cancun|Merida|Monterrey|Matamoros|Mazatlan|Chihuahua|Hermosillo|Tijuana|Bahia_Banderas)/.test(zone)) timeZoneRegion = 'MX';
    else if (/Argentina|Buenos_Aires/.test(zone)) timeZoneRegion = 'AR';
    else if (/La_Paz/.test(zone)) timeZoneRegion = 'BO';
    else if (/Sao_Paulo|Rio_Branco|Belem|Fortaleza|Maceio|Recife|Bahia|Campo_Grande|Cuiaba|Porto_Velho|Boa_Vista|Manaus|Araguaina|Noronha/.test(zone)) timeZoneRegion = 'BR';
    else if (/Santiago/.test(zone)) timeZoneRegion = 'CL';
    else if (/Bogota/.test(zone)) timeZoneRegion = 'CO';
    else if (/Costa_Rica/.test(zone)) timeZoneRegion = 'CR';
    else if (/Havana/.test(zone)) timeZoneRegion = 'CU';
    else if (/Santo_Domingo/.test(zone)) timeZoneRegion = 'DO';
    else if (/Guayaquil/.test(zone)) timeZoneRegion = 'EC';
    else if (/El_Salvador/.test(zone)) timeZoneRegion = 'SV';
    else if (/Guatemala/.test(zone)) timeZoneRegion = 'GT';
    else if (/Tegucigalpa/.test(zone)) timeZoneRegion = 'HN';
    else if (/Managua/.test(zone)) timeZoneRegion = 'NI';
    else if (/Panama/.test(zone)) timeZoneRegion = 'PA';
    else if (/Asuncion/.test(zone)) timeZoneRegion = 'PY';
    else if (/Lima/.test(zone)) timeZoneRegion = 'PE';
    else if (/Montevideo/.test(zone)) timeZoneRegion = 'UY';
    else if (/Caracas/.test(zone)) timeZoneRegion = 'VE';
    else if (/Belize/.test(zone)) timeZoneRegion = 'BZ';
    else if (/Port-au-Prince/.test(zone)) timeZoneRegion = 'HT';
    else if (/Puerto_Rico/.test(zone)) timeZoneRegion = 'PR';
    else if (/Jamaica/.test(zone)) timeZoneRegion = 'JM';
    else timeZoneRegion = languagesInOrder(['es','pt']) ? '419' : 'US';
  }
  if (timeZoneRegion) primaryRegion = timeZoneRegion;
  let region = 'GLOBAL';
  let detectedLanguage = 'en';

  if (primaryRegion === '419' || latinAmerica.has(primaryRegion)) {
    region = 'LATAM';
    detectedLanguage = 'es';
  } else if (europe.has(primaryRegion)) {
    region = 'EUROPA';
    const selected = languagesInOrder(['es','en','pt']);
    detectedLanguage = selected || 'en';
  } else if (asia.has(primaryRegion)) {
    region = 'ASIA';
    const selected = languagesInOrder(['id','ja','zh']);
    if (selected === 'zh') {
      const preferredChinese = locales.find((locale) => locale.base === 'zh');
      detectedLanguage = preferredChinese?.tag.match(/Hant|TW|HK|MO/i) ? 'zh-Hant' : 'zh-Hans';
    } else detectedLanguage = selected || 'en';
  } else if (primaryRegion && ['US','CA','AG','AI','AW','BB','BM','BS','BZ','DM','GD','GY','JM','KN','KY','LC','MS','PR','SR','TT','VC','VG','VI'].includes(primaryRegion)) {
    region = 'AMÉRICA';
    detectedLanguage = 'en';
  } else {
    const firstSupported = locales.map((locale) => locale.base).find((base) => ['es','en','pt','id','ja','zh'].includes(base));
    if (firstSupported === 'zh') {
      const preferredChinese = locales.find((locale) => locale.base === 'zh');
      detectedLanguage = preferredChinese?.tag.match(/Hant|TW|HK|MO/i) ? 'zh-Hant' : 'zh-Hans';
    } else detectedLanguage = firstSupported || 'en';
  }

  const storageKey = 'zynchro-language';
  let savedLanguage = '';
  try { savedLanguage = localStorage.getItem(storageKey) || ''; } catch { /* Storage may be disabled. */ }
  const select = document.querySelector('#language-select');
  const indicator = document.querySelector('#region-indicator');
  const languageTag = { es:'es', en:'en', pt:'pt-PT', id:'id-ID', ja:'ja-JP', 'zh-Hans':'zh-Hans', 'zh-Hant':'zh-Hant' };
  const requestedPageLanguage = document.querySelector('meta[name="site-language"]')?.content || 'auto';
  const routeLanguage = dictionaries[requestedPageLanguage] ? requestedPageLanguage : '';

  function translate(language) {
    const dictionary = dictionaries[language] || dictionaries.en;
    document.documentElement.lang = languageTag[language] || language;
    document.querySelectorAll('[data-i18n]').forEach((element) => {
      const value = dictionary[element.dataset.i18n];
      if (value !== undefined) element.textContent = value;
    });
    document.querySelectorAll('[data-i18n-html]').forEach((element) => {
      const value = dictionary[element.dataset.i18nHtml];
      if (value !== undefined) element.innerHTML = value;
    });
    document.querySelectorAll('[data-i18n-aria]').forEach((element) => {
      const value = dictionary[element.dataset.i18nAria];
      if (value !== undefined) element.setAttribute('aria-label', value);
    });
    document.querySelectorAll('[data-i18n-title]').forEach((element) => {
      const value = dictionary[element.dataset.i18nTitle];
      if (value !== undefined) element.setAttribute('title', value);
    });
    document.querySelectorAll('[data-i18n-alt]').forEach((element) => {
      const value = dictionary[element.dataset.i18nAlt];
      if (value !== undefined) element.setAttribute('alt', value);
    });
    document.title = dictionary['meta.title'];
    const description = document.querySelector('meta[name="description"]');
    if (description) description.setAttribute('content', dictionary['meta.description']);
    if (indicator) indicator.textContent = `${languageNames[language] || language.toUpperCase()} · ${region}`;
    window.ZynchroI18n = { t: (key) => dictionary[key] || dictionaries.en[key] || key };
    window.dispatchEvent(new CustomEvent('zynchro:languagechange', { detail: { language, region } }));
  }

  const initialLanguage = routeLanguage || (savedLanguage && dictionaries[savedLanguage] ? savedLanguage : detectedLanguage);
  translate(initialLanguage);
  if (select) {
    select.value = routeLanguage || (savedLanguage && dictionaries[savedLanguage] ? savedLanguage : 'auto');
    select.addEventListener('change', () => {
      const choice = select.value;
      if (routeLanguage) {
        if (choice === 'auto') {
          try { localStorage.removeItem(storageKey); } catch { /* Automatic mode still works for this navigation. */ }
        }
        const basePath = window.location.pathname.replace(new RegExp(`/${routeLanguage}/?$`), '/');
        const nextPath = choice === 'auto' ? basePath : `${basePath}${choice}/`;
        window.location.assign(`${nextPath}${window.location.hash || ''}`);
        return;
      }
      try {
        if (choice === 'auto') localStorage.removeItem(storageKey);
        else localStorage.setItem(storageKey, choice);
      } catch { /* The selection still applies for this page view. */ }
      translate(choice === 'auto' ? detectedLanguage : choice);
    });
  }
})();
