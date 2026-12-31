<template>
  <div class="dark:text-white flex flex-col min-h-screen">
    <div class="flex mt-2">
      <img
        src="/apple-touch-icon.png"
        alt="Logo"
        class="h-16 ml-2"
        style="animation: spin 10s linear infinite"
      />
      <div class="flex flex-col justify-center ml-2">
        <h1 class="text-xl font-bold">LocalSend</h1>
        <h2 class="leading-none mt-0.5">Web</h2>
      </div>
    </div>

    <div v-if="store.client" class="flex justify-center items-center mt-8 pb-8">
      <div class="flex">
        <div>
          {{ t("index.you") }}<br />
          <span class="font-bold cursor-pointer" @click="updateAlias">{{
            store.client.alias
          }}</span>
        </div>

        <div
          class="inline-block h-12 w-[2px] bg-gray-300 dark:bg-gray-700 mx-4"
        ></div>

        <div class="pr-2">
          <span>
            {{ t("index.pin.label") }}
          </span>
          <br />
          <span class="font-bold cursor-pointer" @click="updatePIN">
            {{ store.pin ?? t("index.pin.none") }}
          </span>
        </div>
      </div>
    </div>

    <div
      v-if="!store.signaling"
      class="flex-1 flex flex-col items-center justify-center text-center px-2"
    >
      <h3 v-if="minDelayFinished" class="text-3xl">
        {{
          webCryptoSupported
            ? t("index.connecting")
            : t("index.webCryptoNotSupported")
        }}
      </h3>
    </div>

    <main
      v-else
      class="flex flex-1 flex-col items-center justify-center px-5 py-6 text-center"
    >
      <Icon
        v-if="!store.peers.length"
        name="material-symbols:devices-outline-rounded"
        class="mb-4 size-14 text-teal-700 dark:text-teal-300"
        aria-hidden="true"
      />
      <h2 class="max-w-lg text-balance text-2xl font-semibold sm:text-3xl">
        {{
          store.peers.length
            ? t("index.transfer.choose")
            : t("index.transfer.open")
        }}
      </h2>
      <p v-if="!store.peers.length" class="mt-3 max-w-md text-balance">
        {{ t("index.transfer.network") }}
      </p>
      <div v-else class="mt-5 w-full max-w-sm space-y-3 text-start">
        <PeerCard
          v-for="peer in store.peers"
          :key="peer.id"
          :peer="peer"
          @click="selectPeer(peer.id)"
        />
      </div>

      <div
        class="mt-8 max-w-md border-t border-gray-300 pt-5 dark:border-gray-700"
      >
        <h3 class="font-semibold text-teal-800 dark:text-teal-300">
          {{ t("index.transfer.direct") }}
        </h3>
        <p
          class="mt-1 text-pretty text-sm leading-6 text-gray-700 dark:text-gray-300"
        >
          {{ t("index.transfer.explanation") }}
        </p>
      </div>
    </main>

    <SessionDialog />
  </div>
</template>

<script setup lang="ts">
import { PeerDeviceType } from "@/services/signaling";
import {
  cancelSession,
  setupConnection,
  startSendSession,
  store,
  updateAliasState,
} from "@/services/store";
import { getAgentInfoString } from "~/utils/userAgent";
import { protocolVersion } from "~/services/webrtc";
import { generateRandomAlias } from "~/utils/alias";
import { removeReceivedLeftovers } from "~/utils/receivedFiles";
import { useFileDialog } from "@vueuse/core";
import SessionDialog from "~/components/dialog/SessionDialog.vue";
import {
  cryptoKeyToPem,
  generateClientTokenFromCurrentTimestamp,
  generateKeyPair,
  isWebCryptoSupported,
  upgradeToEd25519IfSupported,
} from "~/services/crypto";

definePageMeta({
  title: "index.seo.title",
  description: "index.seo.description",
});

const runtimeConfig = useRuntimeConfig();

const { t } = useI18n();

const { open: openFileDialog, onChange } = useFileDialog();

onChange(async (files) => {
  if (!files) return;

  if (files.length === 0) return;

  if (!store.signaling) return;

  await startSendSession({
    files,
    targetId: targetId.value,
    onPin: async () => {
      return prompt(t("index.enterPin"));
    },
  });
});

const minDelayFinished = ref(false);
const webCryptoSupported = ref(true);

const targetId = ref("");

const selectPeer = (id: string) => {
  targetId.value = id;
  openFileDialog();
};

const updateAlias = async () => {
  if (!store.client) return;

  const current = store.client;
  if (!current) return;

  const alias = prompt(t("index.enterAlias"), current.alias);
  if (!alias || !store.signaling) return;

  store.signaling.send({
    type: "UPDATE",
    info: {
      alias: alias,
      version: current.version,
      deviceModel: current.deviceModel,
      deviceType: current.deviceType,
      token: current.token,
    },
  });

  updateAliasState(alias);
};

const updatePIN = async () => {
  const pin = prompt(t("index.enterPin"));
  if (typeof pin === "string") {
    store.pin = pin ? pin : null;
  }
};

onMounted(async () => {
  webCryptoSupported.value = isWebCryptoSupported();

  // Closing the tab mid-transfer would leave the peer to find out from ICE
  // timeouts, about 16 s later. Ending the session tells it right away.
  window.addEventListener("pagehide", cancelSession);

  setTimeout(() => {
    // to prevent flickering during initial connection
    // i.e. show blank screen instead of "Connecting..."
    minDelayFinished.value = true;
  }, 1000);

  if (!webCryptoSupported.value) {
    console.error("Web Crypto API is not supported in this browser.");
    return;
  }

  removeReceivedLeftovers();

  await upgradeToEd25519IfSupported();

  store.key = await generateKeyPair();

  console.log(await cryptoKeyToPem(store.key.publicKey));

  const userAgent = navigator.userAgent;
  const token = await generateClientTokenFromCurrentTimestamp(store.key);

  const info = {
    alias: generateRandomAlias(),
    version: protocolVersion,
    deviceModel: getAgentInfoString(userAgent),
    deviceType: PeerDeviceType.web,
    token: token,
  };

  await setupConnection({
    url: runtimeConfig.public.signalingUrl,
    stunUrl: runtimeConfig.public.stunUrl,
    info,
    onPin: async () => {
      return prompt(t("index.enterPin"));
    },
  });
});
</script>

<style>
@keyframes spin {
  from {
    transform: rotate(0deg);
  }
  to {
    transform: rotate(360deg);
  }
}
</style>
