// FraudGuard mobile : coque Expo qui affiche l'application web (PWA) servie par l'API.
// Aucune logique métier ici : tout reste côté serveur (src/fraudguard/api) et frontend/.
import { useRef, useState } from 'react';
import { ActivityIndicator, Linking, Pressable, StyleSheet, Text, View } from 'react-native';
import { StatusBar } from 'expo-status-bar';
import Constants from 'expo-constants';
import { SafeAreaProvider, SafeAreaView } from 'react-native-safe-area-context';
import { WebView } from 'react-native-webview';

const API_PORT = 8070;

// Adresse de l'API : EXPO_PUBLIC_FRAUDGUARD_URL si définie, sinon le PC qui sert
// le bundle Expo (même réseau Wi-Fi), sur le port de l'API.
function serverUrl() {
  const fromEnv = process.env.EXPO_PUBLIC_FRAUDGUARD_URL;
  if (fromEnv) return fromEnv.replace(/\/+$/, '') + '/';
  const hostUri = Constants.expoConfig?.hostUri ?? '';
  const host = hostUri.split(':')[0] || 'localhost';
  return `http://${host}:${API_PORT}/`;
}

const URL = serverUrl();
const ORIGIN = URL.replace(/\/$/, '');

export default function App() {
  const webview = useRef(null);
  const [error, setError] = useState(null);

  return (
    <SafeAreaProvider>
      <SafeAreaView style={styles.root} edges={['top', 'bottom']}>
        <StatusBar style="light" />
        {error ? (
          <View style={styles.center}>
            <Text style={styles.title}>Serveur FraudGuard injoignable</Text>
            <Text style={styles.text}>{URL}</Text>
            <Text style={styles.text}>
              Vérifiez que l'API tourne sur le PC, que le téléphone est sur le même Wi-Fi
              et que le pare-feu autorise le port {API_PORT}.
            </Text>
            <Pressable
              style={styles.button}
              onPress={() => {
                setError(null);
                webview.current?.reload();
              }}
            >
              <Text style={styles.buttonText}>Réessayer</Text>
            </Pressable>
          </View>
        ) : null}
        <WebView
          ref={webview}
          source={{ uri: URL }}
          style={[styles.web, error && styles.hidden]}
          startInLoadingState
          renderLoading={() => (
            <View style={[styles.center, StyleSheet.absoluteFill]}>
              <ActivityIndicator size="large" color="#3b82f6" />
            </View>
          )}
          javaScriptEnabled
          domStorageEnabled
          sharedCookiesEnabled
          pullToRefreshEnabled
          setSupportMultipleWindows={false}
          onError={(e) => setError(e.nativeEvent.description || 'erreur réseau')}
          // Les liens externes s'ouvrent dans le navigateur, l'application reste dans la WebView.
          onShouldStartLoadWithRequest={(req) => {
            if (req.url.startsWith(ORIGIN) || req.url.startsWith('about:')) return true;
            Linking.openURL(req.url);
            return false;
          }}
        />
      </SafeAreaView>
    </SafeAreaProvider>
  );
}

const styles = StyleSheet.create({
  root: { flex: 1, backgroundColor: '#070f26' },
  web: { flex: 1, backgroundColor: '#070f26' },
  hidden: { display: 'none' },
  center: {
    flex: 1,
    alignItems: 'center',
    justifyContent: 'center',
    padding: 24,
    backgroundColor: '#070f26',
  },
  title: { color: '#fff', fontSize: 18, fontWeight: '700', marginBottom: 12 },
  text: { color: '#cbd5e1', textAlign: 'center', marginBottom: 10 },
  button: {
    marginTop: 12,
    backgroundColor: '#2563eb',
    paddingVertical: 12,
    paddingHorizontal: 28,
    borderRadius: 10,
  },
  buttonText: { color: '#fff', fontWeight: '700' },
});
