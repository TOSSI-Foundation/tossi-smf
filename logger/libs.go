// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package logger

// The shared libraries (util, openapi, ngap, nas) build their own zap loggers: separate logging
// boundaries that the NF's base logger does not cover. Their loggers are wrapped here, once, in
// the redacting core; each keeps its own level control (the inner core) and fields.

import (
	nasLogger "github.com/TOSSI-Foundation/Tossi-libs/nas/logger"
	ngapLogger "github.com/TOSSI-Foundation/Tossi-libs/ngap/logger"
	openapiLogger "github.com/TOSSI-Foundation/Tossi-libs/openapi/logger"
	utilLogger "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"go.uber.org/zap"
)

// LibraryLoggers are the library loggers this NF wraps (for tests).
func LibraryLoggers() map[string]*zap.SugaredLogger {
	return map[string]*zap.SugaredLogger{
		"utilLogger.DrsmLog":        utilLogger.DrsmLog,
		"utilLogger.FsmLog":         utilLogger.FsmLog,
		"utilLogger.MongoapiLog":    utilLogger.MongoapiLog,
		"utilLogger.Util3GPPLog":    utilLogger.Util3GPPLog,
		"utilLogger.UtilLog":        utilLogger.UtilLog,
		"openapiLogger.NrfcacheLog": openapiLogger.NrfcacheLog,
		"openapiLogger.OpenapiLog":  openapiLogger.OpenapiLog,
		"ngapLogger.AperLog":        ngapLogger.AperLog,
		"ngapLogger.NgapLog":        ngapLogger.NgapLog,
		"nasLogger.ConvertLog":      nasLogger.ConvertLog,
		"nasLogger.NasLog":          nasLogger.NasLog,
		"nasLogger.NasMsgLog":       nasLogger.NasMsgLog,
		"nasLogger.SecurityLog":     nasLogger.SecurityLog,
	}
}

func wrapLibrary(l *zap.SugaredLogger) *zap.SugaredLogger {
	if l == nil {
		return nil
	}
	return l.Desugar().WithOptions(zap.WrapCore(NewRedactingCore)).Sugar()
}

func init() {
	utilLogger.DrsmLog = wrapLibrary(utilLogger.DrsmLog)
	utilLogger.FsmLog = wrapLibrary(utilLogger.FsmLog)
	utilLogger.MongoapiLog = wrapLibrary(utilLogger.MongoapiLog)
	utilLogger.Util3GPPLog = wrapLibrary(utilLogger.Util3GPPLog)
	utilLogger.UtilLog = wrapLibrary(utilLogger.UtilLog)
	openapiLogger.NrfcacheLog = wrapLibrary(openapiLogger.NrfcacheLog)
	openapiLogger.OpenapiLog = wrapLibrary(openapiLogger.OpenapiLog)
	ngapLogger.AperLog = wrapLibrary(ngapLogger.AperLog)
	ngapLogger.NgapLog = wrapLibrary(ngapLogger.NgapLog)
	nasLogger.ConvertLog = wrapLibrary(nasLogger.ConvertLog)
	nasLogger.NasLog = wrapLibrary(nasLogger.NasLog)
	nasLogger.NasMsgLog = wrapLibrary(nasLogger.NasMsgLog)
	nasLogger.SecurityLog = wrapLibrary(nasLogger.SecurityLog)
}
