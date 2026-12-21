package server

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	cryptorand "crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math"
	"math/big"
	"net"
	"path"
	"time"

	"k8s.io/apiserver/pkg/server/dynamiccertificates"
	"k8s.io/apiserver/pkg/server/options"
	certutil "k8s.io/client-go/util/cert"
	"k8s.io/client-go/util/keyutil"
	"k8s.io/klog/v2"
	netutils "k8s.io/utils/net"
)

// maybeDefaultWithECDSASelfSignedCerts mirrors options.SecureServingOptions.MaybeDefaultWithSelfSignedCerts
// while generating ECDSA P-256 keys instead of RSA-2048 for dramatically faster startup.
func maybeDefaultWithECDSASelfSignedCerts(s *options.SecureServingOptions, publicAddress string, alternateDNS []string, alternateIPs []net.IP) error {
	if s == nil || (s.BindPort == 0 && s.Listener == nil) {
		return nil
	}
	keyCert := &s.ServerCert.CertKey
	if len(keyCert.CertFile) != 0 || len(keyCert.KeyFile) != 0 || s.ServerCert.GeneratedCert != nil {
		return nil
	}
	if len(s.ServerCert.FixtureDirectory) > 0 {
		return s.MaybeDefaultWithSelfSignedCerts(publicAddress, alternateDNS, alternateIPs)
	}

	canReadCertAndKey := false
	if len(s.ServerCert.CertDirectory) > 0 {
		if len(s.ServerCert.PairName) == 0 {
			return fmt.Errorf("PairName is required if CertDirectory is set")
		}
		keyCert.CertFile = path.Join(s.ServerCert.CertDirectory, s.ServerCert.PairName+".crt")
		keyCert.KeyFile = path.Join(s.ServerCert.CertDirectory, s.ServerCert.PairName+".key")
		canRead, err := certutil.CanReadCertAndKey(keyCert.CertFile, keyCert.KeyFile)
		if err != nil {
			return err
		}
		canReadCertAndKey = canRead
	}

	if canReadCertAndKey {
		return nil
	}

	if s.BindAddress.IsUnspecified() {
		alternateDNS = append(alternateDNS, "localhost")
	} else {
		alternateIPs = append(alternateIPs, s.BindAddress)
	}

	certPEM, keyPEM, err := generateECDSASelfSignedCertKey(publicAddress, alternateIPs, alternateDNS)
	if err != nil {
		return fmt.Errorf("unable to generate self signed cert: %v", err)
	}

	if len(keyCert.CertFile) > 0 && len(keyCert.KeyFile) > 0 {
		if err := certutil.WriteCert(keyCert.CertFile, certPEM); err != nil {
			return err
		}
		if err := keyutil.WriteKey(keyCert.KeyFile, keyPEM); err != nil {
			return err
		}
		klog.Infof("Generated ECDSA self-signed cert (%s, %s)", keyCert.CertFile, keyCert.KeyFile)
		return nil
	}

	s.ServerCert.GeneratedCert, err = dynamiccertificates.NewStaticCertKeyContent("Generated ECDSA self signed cert", certPEM, keyPEM)
	if err != nil {
		return err
	}
	klog.Infof("Generated ECDSA self-signed cert in-memory")
	return nil
}

func generateECDSASelfSignedCertKey(host string, alternateIPs []net.IP, alternateDNS []string) ([]byte, []byte, error) {
	validFrom := time.Now().Add(-time.Hour)
	maxAge := 365 * 24 * time.Hour

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
	if err != nil {
		return nil, nil, err
	}
	caSerial, err := randomSerialNumber()
	if err != nil {
		return nil, nil, err
	}
	caTemplate := x509.Certificate{
		SerialNumber: caSerial,
		Subject: pkix.Name{
			CommonName: fmt.Sprintf("%s-ca@%d", host, time.Now().Unix()),
		},
		NotBefore:             validFrom,
		NotAfter:              validFrom.Add(maxAge),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(cryptorand.Reader, &caTemplate, &caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, nil, err
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return nil, nil, err
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
	if err != nil {
		return nil, nil, err
	}
	leafSerial, err := randomSerialNumber()
	if err != nil {
		return nil, nil, err
	}
	leafTemplate := x509.Certificate{
		SerialNumber: leafSerial,
		Subject: pkix.Name{
			CommonName: fmt.Sprintf("%s@%d", host, time.Now().Unix()),
		},
		NotBefore:             validFrom,
		NotAfter:              validFrom.Add(maxAge),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	if ip := netutils.ParseIPSloppy(host); ip != nil {
		leafTemplate.IPAddresses = append(leafTemplate.IPAddresses, ip)
	} else {
		leafTemplate.DNSNames = append(leafTemplate.DNSNames, host)
	}
	leafTemplate.IPAddresses = append(leafTemplate.IPAddresses, alternateIPs...)
	leafTemplate.DNSNames = append(leafTemplate.DNSNames, alternateDNS...)

	leafDER, err := x509.CreateCertificate(cryptorand.Reader, &leafTemplate, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		return nil, nil, err
	}

	var certBuf bytes.Buffer
	if err := pem.Encode(&certBuf, &pem.Block{Type: certutil.CertificateBlockType, Bytes: leafDER}); err != nil {
		return nil, nil, err
	}
	if err := pem.Encode(&certBuf, &pem.Block{Type: certutil.CertificateBlockType, Bytes: caDER}); err != nil {
		return nil, nil, err
	}

	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		return nil, nil, err
	}
	var keyBuf bytes.Buffer
	if err := pem.Encode(&keyBuf, &pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}); err != nil {
		return nil, nil, err
	}

	return certBuf.Bytes(), keyBuf.Bytes(), nil
}

func randomSerialNumber() (*big.Int, error) {
	serial, err := cryptorand.Int(cryptorand.Reader, new(big.Int).SetInt64(math.MaxInt64-1))
	if err != nil {
		return nil, err
	}
	return new(big.Int).Add(serial, big.NewInt(1)), nil
}
